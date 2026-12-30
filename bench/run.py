#!/usr/bin/env python3
"""Run paired benchmark trials. The C++ clients own the workload clock."""

import argparse
import json
from pathlib import Path
import select
import socket
import subprocess
import sys
import uuid
from contextlib import contextmanager
from datetime import datetime, timezone

ROOT = Path(__file__).resolve().parents[1]
WORKLOADS = ("baseline", "bulk", "mixed", "competing")


def checkout():
    def git(*args):
        return subprocess.check_output(["git", "-C", str(ROOT), *args], text=True).strip()

    try:
        return {"revision": git("rev-parse", "HEAD"), "dirty": bool(git("status", "--porcelain"))}
    except (OSError, subprocess.CalledProcessError):
        return None


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


@contextmanager
def server(args, backend):
    if backend in args.remote:
        yield args.remote[backend]
        return

    port = 0 if backend == "tcp" else free_port()
    command = [str(args.binary), "server", "--backend", backend, "--port", str(port)]
    if backend == "quic":
        command.extend(("--cert", args.quic_cert, "--key", args.quic_key))
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as proc:
        try:
            readable, _, _ = select.select([proc.stdout], [], [], 15)
            ready = proc.stdout.readline().split() if readable else []
            if len(ready) != 4 or ready[:2] != ["READY", backend]:
                raise RuntimeError(f"{backend} server failed to start")
            if backend == "tcp":
                port = int(ready[3])
                if not 1 <= port <= 65535:
                    raise RuntimeError("TCP server did not report a bound port")
            yield "127.0.0.1", port
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def client_command(args, backend, workload, host, port, bulk_bytes, flight_bytes, update_hz, bind, label, flow, target, mode):
    options = {
        "backend": backend,
        "host": host,
        "port": port,
        "bind": bind,
        "path": args.path,
        "trial-id": label,
        "flow": flow,
        "workload": workload,
        "duration-ms": args.duration_ms,
        "warmup-ms": args.warmup_ms,
        "timeout-ms": args.timeout_ms,
        "grace-ms": args.grace_ms,
        "bulk-bytes": bulk_bytes,
        "flight-bytes": flight_bytes,
        "small-bytes": args.small_bytes,
        "update-hz": update_hz,
    }
    if target:
        options["bulk-mbps"] = target
    if mode:
        options["update-mode"] = mode
    if args.update_timing and workload in ("mixed", "competing"):
        options["update-timing"] = 1
    if args.sample_ms:
        options["sample-ms"] = args.sample_ms
    if args.diagnostics and backend == "custom":
        options["diagnostics"] = 1
    if backend == "quic":
        options["trust"] = args.quic_trust
    command = [str(args.binary), "client"]
    for key, value in options.items():
        command.extend((f"--{key}", str(value)))
    return command


@contextmanager
def clients(commands):
    processes = []
    try:
        for command in commands:
            processes.append(subprocess.Popen(command, stdout=subprocess.PIPE, text=True))
        yield processes
    finally:
        for proc in processes:
            if proc.poll() is None:
                proc.kill()
            proc.wait()


def run_trial(args, backend, workload, bulk_bytes, flight_bytes, update_hz, label, target, mode):
    with server(args, backend) as (host, port):
        binds = args.sender_binds if workload == "competing" else args.sender_binds[:1]
        commands = [client_command(args, backend, workload, host, port, bulk_bytes, flight_bytes, update_hz, bind, label, flow, target, mode)
                    for flow, bind in enumerate(binds, 1)]
        # Allow for setup, both control exchanges, and the measurement and warmup windows.
        timeout = (args.duration_ms + args.warmup_ms + 8 * args.timeout_ms) / 1000 + 5
        with clients(commands) as processes:
            records = []
            for proc in processes:
                output, _ = proc.communicate(timeout=timeout)
                if proc.returncode:
                    raise RuntimeError(f"{backend} {workload} client exited with status {proc.returncode}")
                records.append(json.loads(output))
    return records


def parse():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=lambda path: Path(path).resolve())
    parser.add_argument("--output", required=True, type=Path, help="Append JSONL records to this path")
    parser.add_argument("--backend", action="append", choices=("custom", "tcp", "enet", "gns", "quic"))
    parser.add_argument("--workload", action="append", choices=WORKLOADS)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--duration-ms", type=int, default=3000)
    parser.add_argument("--warmup-ms", type=int, default=1000)
    parser.add_argument("--timeout-ms", type=int, default=15000)
    parser.add_argument("--grace-ms", type=int, default=500)
    parser.add_argument("--small-bytes", type=int, default=64)
    parser.add_argument("--bulk-bytes", action="append", type=int, help="Repeat for a message size sweep")
    parser.add_argument("--flight-bytes", action="append", type=int, help="Repeat to sweep the bulk backlog cap")
    parser.add_argument("--bulk-mbps", action="append", type=int,
                        help="Per-flow bulk target in Mbps, repeatable. Default: 0 (saturated) and 20")
    parser.add_argument("--update-mode", action="append", choices=("unordered", "sequenced"),
                        help="Custom updates and echoes. Defaults to both modes")
    parser.add_argument("--update-timing", action="store_true", help="Collect local timing breakdowns")
    parser.add_argument("--update-hz", action="append", type=int, help="Repeat to sweep the update offer rate")
    parser.add_argument("--path", default="loopback")
    parser.add_argument("--server-description", help="Remote build revision, host/OS, and any tunnel MTU")
    parser.add_argument("--artifact", action="append", default=[], help="Path or identifier for a capture/counters file")
    parser.add_argument("--remote", action="append", default=[], metavar="BACKEND=IP:PORT",
                        help="Use an already running server for this backend")
    parser.add_argument("--sender-bind", action="append", dest="sender_binds",
                        help="Up to two client IPv4 addresses, one per competing flow")
    parser.add_argument("--sample-ms", type=int, default=0, help="Record measurement intervals, e.g. 250 ms")
    parser.add_argument("--diagnostics", action="store_true", help="Sample custom sender diagnostics")
    parser.add_argument("--quic-cert", help="PEM certificate for a local QUIC server")
    parser.add_argument("--quic-key", help="PEM key for a local QUIC server")
    parser.add_argument("--quic-trust", help="PEM trust file for QUIC clients")
    args = parser.parse_args()
    if args.sample_ms and not 50 <= args.sample_ms <= args.duration_ms:
        parser.error("--sample-ms must be zero or between 50 and --duration-ms")
    args.backend = args.backend or ["custom"]
    args.workload = args.workload or list(WORKLOADS)
    args.bulk_bytes = args.bulk_bytes or [1024, 16 * 1024]
    args.flight_bytes = args.flight_bytes or [256 * 1024]
    args.update_hz = args.update_hz or [60]
    args.bulk_mbps = args.bulk_mbps or [0, 20]
    if not all(0 <= rate <= 100000 for rate in args.bulk_mbps):
        parser.error("--bulk-mbps must be between 0 and 100000")
    args.update_mode = args.update_mode or ["unordered", "sequenced"]
    if min(args.flight_bytes) < max(args.bulk_bytes):
        parser.error("each --flight-bytes must be at least as large as the largest --bulk-bytes")
    args.sender_binds = args.sender_binds or ["0.0.0.0", "0.0.0.0"]
    if len(args.sender_binds) == 1:
        args.sender_binds *= 2
    if len(args.sender_binds) != 2 or args.repeats < 1:
        parser.error("provide at most two sender addresses and at least one repeat")

    remote = {}
    for entry in args.remote:
        try:
            backend, address = entry.split("=", 1)
            ip, port = address.rsplit(":", 1)
            port = int(port)
            socket.inet_aton(ip)
            if backend not in args.backend or backend in remote or not 1 <= port <= 65535:
                raise ValueError
            remote[backend] = (ip, port)
        except (ValueError, OSError):
            parser.error(f"invalid remote server: {entry}")
    if remote and args.path == "loopback":
        parser.error("describe the remote path with --path")
    if remote and not args.server_description:
        parser.error("record the remote host and build with --server-description")
    if "quic" in args.backend:
        if not args.quic_trust:
            parser.error("--quic-trust is required for QUIC clients")
        if "quic" not in remote and not (args.quic_cert and args.quic_key):
            parser.error("--quic-cert and --quic-key are required for a local QUIC server")
    args.remote = remote
    return args


def scenarios(args):
    for workload in args.workload:
        sizes = args.bulk_bytes if workload != "baseline" else args.bulk_bytes[:1]
        caps = args.flight_bytes if workload != "baseline" else args.flight_bytes[:1]
        rates = args.update_hz if workload in ("mixed", "competing") else args.update_hz[:1]
        for size in sizes:
            for cap in caps:
                for rate in rates:
                    for target in ([0] if workload == "baseline" else args.bulk_mbps):
                        yield workload, size, cap, rate, target


def main():
    args = parse()
    run_id = uuid.uuid4().hex
    source = checkout()
    failures = 0
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with args.output.open("a", encoding="utf-8") as output:
        for workload, size, cap, rate, target in scenarios(args):
            variants = [(backend, mode) for backend in args.backend
                        for mode in (args.update_mode if backend == "custom" and
                                     workload in ("mixed", "competing") else [None])]
            for repeat in range(args.repeats):
                # Rotate the order so the same backend doesn't always run first.
                offset = repeat % len(variants)
                order = variants[offset:] + variants[:offset]
                for backend, mode in order:
                    label = f"{run_id}/{backend}/{mode or 'native'}/{workload}/{size}/{cap}/{rate}/{target}/{repeat + 1}"
                    try:
                        records = run_trial(args, backend, workload, size, cap, rate, label, target, mode)
                    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
                        failures += 1
                        failure = dict(schema=1, status="failed", run_id=run_id, trial_id=label,
                                       transport=backend, workload=workload, repeat=repeat + 1,
                                       path=args.path, bulk_message_bytes=size,
                                       bulk_flight_limit_bytes=cap, update_hz=rate,
                                       bulk_target_mbps=target, update_mode=mode,
                                       error=str(error), runner_checkout=source)
                        output.write(json.dumps(failure, allow_nan=False) + "\n")
                        output.flush()
                        print(f"{label}: {error}", file=sys.stderr)
                        continue
                    completed = datetime.now(timezone.utc).isoformat()
                    for flow, record in enumerate(records, 1):
                        if target and not record.get("bulk_target_met"):
                            print(f"{label} flow {flow}: missed {target} Mbps target", file=sys.stderr)
                        record.update(status="ok", run_id=run_id, repeat=repeat + 1, flow=flow, flows=len(records),
                                      completed_utc=completed, runner_checkout=source,
                                      server_description=args.server_description or
                                      ("remote" if backend in args.remote else "same host and binary"),
                                      artifacts=args.artifact)
                        output.write(json.dumps(record, allow_nan=False) + "\n")
                    output.flush()
                    print(f"{backend} {mode or 'native'} target={target} {workload} {size} B cap={cap} update_hz={rate} trial {repeat + 1}: {len(records)} flow(s)",
                          file=sys.stderr)
    if failures:
        raise RuntimeError(f"{failures} trial(s) failed, see {args.output}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        raise SystemExit(f"bench/run.py: {error}") from error
