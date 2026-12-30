#!/usr/bin/env python3
"""Compare transports with the same two-client Sauerbraten co-op edit session."""

import argparse
import json
import os
import platform
import resource
import select
import socket
import subprocess
import tempfile
import time
from contextlib import ExitStack
from pathlib import Path

BACKENDS = ("enet", "tcp", "custom")


def free_ports():
    for _ in range(20):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as picker:
            picker.bind(("127.0.0.1", 0))
            port = picker.getsockname()[1]
            if port == 65535:
                continue
            try:
                with ExitStack() as pair:
                    for candidate in (port, port + 1):
                        udp = pair.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
                        udp.bind(("127.0.0.1", candidate))
                return port
            except OSError:
                continue
    raise RuntimeError("could not find adjacent game and server-info ports")


def wait_for_server(proc):
    output = b""
    deadline = time.monotonic() + 10
    while b"dedicated server started" not in output and time.monotonic() < deadline:
        if not select.select([proc.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
            break
        chunk = os.read(proc.stdout.fileno(), 4096)
        if not chunk:
            break
        output += chunk
    if b"dedicated server started" not in output:
        raise RuntimeError(f"dedicated server failed to start\n{output.decode(errors='replace')}")


def trial(args, backend):
    env = dict(os.environ, CUBE2_TRANSPORT=backend)
    port = free_ports()
    with tempfile.TemporaryDirectory(prefix="cube2-trial-") as directory:
        Path(directory, "server-init.cfg").write_text("updatemaster 0\nmaxclients 4\n")
        command = [args.server, f"-j{port}", "-i127.0.0.1", "-m"]
        row = None
        with subprocess.Popen(command, cwd=directory, env=env, stdout=subprocess.PIPE,
                              stderr=subprocess.STDOUT) as server:
            try:
                wait_for_server(server)
                result = subprocess.run([args.client, "127.0.0.1", str(port), str(args.seconds)],
                                        env=env, text=True, capture_output=True, timeout=args.seconds + 35)
                if result.returncode:
                    raise RuntimeError(result.stderr.strip())
                row = json.loads(result.stdout)
            finally:
                before = resource.getrusage(resource.RUSAGE_CHILDREN)
                server.terminate()
                try:
                    output, _ = server.communicate(timeout=3)
                except subprocess.TimeoutExpired:
                    server.kill()
                    output, _ = server.communicate()
                after = resource.getrusage(resource.RUSAGE_CHILDREN)
                if output and row is None:
                    print(output.decode(errors="replace"), end="", flush=True)
    row["server_cpu_ms"] = round(1000 * (after.ru_utime + after.ru_stime -
                                         before.ru_utime - before.ru_stime), 3)
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--server", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--client", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--output", required=True, type=Path, help="New JSONL results file")
    parser.add_argument("--backend", action="append", choices=BACKENDS)
    parser.add_argument("--seconds", type=int, default=10)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.repeats < 1 or not 1 <= args.seconds <= 120:
        parser.error("seconds must be 1–120 and repeats must be positive")
    backends = tuple(dict.fromkeys(args.backend or BACKENDS))
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("x") as results:
        for repeat in range(args.repeats):
            for offset in range(len(backends)):
                backend = backends[(repeat + offset) % len(backends)]
                row = trial(args, backend)
                row.update(transport=backend, repeat=repeat + 1, duration_s=args.seconds,
                           path="IPv4 loopback", system=platform.platform())
                print(json.dumps(row), file=results, flush=True)
                print(f"{backend} trial {repeat + 1}: {row['movement']['received']}/"
                      f"{row['movement']['offered']} forward positions, "
                      f"{row['chat']['received']}/{row['chat']['offered']} chat events", flush=True)


if __name__ == "__main__":
    main()
