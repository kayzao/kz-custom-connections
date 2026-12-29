"""Exercise the TCP benchmark through the runner and a raw TCP peer."""

import json
from pathlib import Path
import select
import socket
import struct
import subprocess
import sys
import tempfile


BEGIN, READY, PING, PONG, END, REPORT = 1, 2, 3, 4, 9, 10
MAX_MESSAGE_SIZE = 256 * 1024
HEADER = struct.Struct("<BQQ")
LENGTH = struct.Struct("!I")


def recv_exact(peer, size):
    data = bytearray()
    while len(data) < size:
        chunk = peer.recv(size - len(data))
        if not chunk:
            raise AssertionError("TCP peer closed before completing a frame")
        data.extend(chunk)
    return data


def frame(kind, sequence=0):
    return LENGTH.pack(HEADER.size) + HEADER.pack(kind, 1, sequence)


def receive(peer):
    size, = LENGTH.unpack(recv_exact(peer, LENGTH.size))
    return recv_exact(peer, size)


def connect(port):
    return socket.create_connection(("127.0.0.1", port), timeout=5)


def check_framing(port):
    with connect(port) as peer:
        begin = frame(BEGIN)
        # Split the length prefix, then split the body across separate writes.
        for part in (begin[:2], begin[2:8]):
            peer.sendall(part)
            assert not select.select([peer], [], [], 0.03)[0]
        peer.sendall(begin[8:])
        assert receive(peer) == HEADER.pack(READY, 1, 0)

        # A single write may also contain several complete frames.
        peer.sendall(frame(PING, 7) + frame(PING, 8) + frame(END))
        assert receive(peer) == HEADER.pack(PONG, 1, 7)
        assert receive(peer) == HEADER.pack(PONG, 1, 8)
        report = receive(peer)
        assert HEADER.unpack_from(report) == (REPORT, 1, 0)
        assert struct.unpack_from("<7Q", report, HEADER.size)[2] == 2


def check_server(binary):
    with subprocess.Popen([binary, "server", "--backend", "tcp", "--port", "0"],
                          stdout=subprocess.PIPE, text=True) as server:
        try:
            assert select.select([server.stdout], [], [], 5)[0], "server failed to announce readiness"
            marker, backend, host, port = server.stdout.readline().split()
            assert (marker, backend, host) == ("READY", "tcp", "127.0.0.1")
            port = int(port)
            with connect(port) as peer:
                peer.sendall(LENGTH.pack(MAX_MESSAGE_SIZE + 1))
                assert peer.recv(1) == b"", "server must close a peer with an invalid frame size"
            with connect(port) as peer:
                peer.sendall(frame(BEGIN)[:-1])
                peer.shutdown(socket.SHUT_WR)
                assert peer.recv(1) == b"", "server must close a peer at a truncated frame"
            check_framing(port)
            check_runner(binary, port)
        finally:
            server.terminate()
            server.wait(timeout=5)


def check_runner(binary, port=None):
    with tempfile.TemporaryDirectory() as directory:
        results = Path(directory) / "tcp.jsonl"
        command = [sys.executable, Path(__file__).with_name("run.py"), "--binary", binary,
                   "--backend", "tcp", "--bulk-mbps", "0", "--output", results, "--repeats", "1",
                   "--duration-ms", "175", "--warmup-ms", "50", "--grace-ms", "0",
                   "--timeout-ms", "3000", "--bulk-bytes", str(MAX_MESSAGE_SIZE),
                   "--flight-bytes", str(2 * 1024 * 1024)]
        if port is not None:
            command.extend(["--remote", f"tcp=127.0.0.1:{port}", "--path", "existing listener",
                            "--server-description", "local TCP test server"])
        subprocess.run(command, check=True)
        records = [json.loads(line) for line in results.read_text().splitlines()]

    assert [(row["workload"], row["flow"]) for row in records] == [
        ("baseline", 1), ("bulk", 1), ("mixed", 1), ("competing", 1), ("competing", 2)]
    for row in records:
        assert row["status"] == "ok"
        assert row["transport"] == "tcp" and not row["encrypted"]
        assert row["update_delivery"] == "reliable_ordered"
        assert row["bulk_queued_bytes"] == row["bulk_delivered_bytes"]
        if row["workload"] != "baseline":
            assert row["bulk_delivered"] > 0
            assert row["reliable_queue_refusals"] > 0
        else:
            assert row["rtt"]["samples"] > 0
        if row["workload"] in ("mixed", "competing"):
            assert row["updates_offered"] == row["updates_missed"] + row["updates_rejected"] + row["updates_queued"]
            assert row["updates_queued"] == row["updates_delivered"] > 0
            assert row["rtt"]["samples"] > 0


if __name__ == "__main__":
    check_server(sys.argv[1])
    check_runner(sys.argv[1])
