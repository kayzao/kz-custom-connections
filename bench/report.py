#!/usr/bin/env python3
"""Summarize independent JSONL trials and optionally plot their spread."""

import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import median
import sys


def metric_values(record):
    yield "goodput_mbps", record.get("bulk_goodput_mbps")
    yield "setup_ms", record["setup_ms"]
    yield "client_cpu_ms", record["client_cpu_ms"]
    yield "drain_ms", record.get("drain_ms")
    if record.get("bulk_queued"):
        yield "bulk_outstanding_peak_kib", record["bulk_outstanding_peak_bytes"] / 1024
    if (diag := record.get("diagnostics")) and record.get("bulk_delivered_bytes"):
        # The sender counters cover the offer interval while delivery counts include drain.
        if "udp_datagrams_sent" in diag:
            yield "offer_dgrams_per_bulk_mib", diag["udp_datagrams_sent"] * 1024**2 / record["bulk_delivered_bytes"]
    yield "p99_rtt_ms", record["rtt"]["p99_ms"]
    if record["updates_offered"]:
        yield "updates_missed_pct", 100 * record["updates_missed"] / record["updates_offered"]
        yield "updates_rejected_pct", 100 * record["updates_rejected"] / record["updates_offered"]
        yield "updates_delivered_pct", 100 * record["updates_delivered"] / record["updates_offered"]
        yield "update_echo_pct", 100 * record["rtt"]["samples"] / record["updates_offered"]


def summarize(paths):
    groups = defaultdict(list)
    failures = 0
    for path in paths:
        with path.open(encoding="utf-8") as source:
            for line in source:
                if not line.strip():
                    continue
                record = json.loads(line)
                if record.get("status") == "failed":
                    failures += 1
                    continue
                size = record["small_message_bytes"] if record["workload"] == "baseline" else record["bulk_message_bytes"]
                group = (record["path"], record["workload"], record["transport"],
                         record["library_version"], record["build_revision"], record["build_type"],
                         record.get("send_policy", "unspecified"),
                         size, record["small_message_bytes"], record["update_hz"], record["duration_ms"],
                         record["warmup_ms"], record["bulk_flight_limit_bytes"], record["grace_ms"],
                         record["client_host"], record.get("client_bind"), record.get("server_address"),
                         record.get("server_description"), bool(record.get("diagnostics")),
                         record.get("flow", 1), record.get("flows", 1))
                for metric, value in metric_values(record):
                    if value is not None:
                        groups[group + (metric,)].append(value)
    fields = ("path", "workload", "transport", "version", "revision", "build_type", "send_policy", "message_bytes",
              "small_message_bytes", "update_hz", "duration_ms", "warmup_ms", "flight_bytes", "grace_ms",
              "client_host", "client_bind", "server_address", "server_description", "diagnostics",
              "flow", "flows", "metric")
    if failures:
        print(f"{failures} failed trial(s) recorded in the input", file=sys.stderr)
    return [dict(zip(fields, key), trials=len(values), minimum=min(values), median=median(values),
                 maximum=max(values)) for key, values in sorted(groups.items(), key=lambda item: str(item[0]))]


def plot(rows, path, metric):
    import matplotlib.pyplot as plt

    rows = [row for row in rows if row["metric"] == metric]
    if not rows:
        raise ValueError(f"no rows contain metric {metric}")
    labels = [f"{r['transport']} {r['version']} · {r['workload']} · {r['message_bytes']} B"
              f" · cap {r['flight_bytes'] / 1024:g} KiB · {r['update_hz']} Hz"
              f" · {r['path']} · flow {r['flow']} · {r['revision'][:8]}" for r in rows]
    values = [r["median"] for r in rows]
    error = [[r["median"] - r["minimum"] for r in rows], [r["maximum"] - r["median"] for r in rows]]
    fig, ax = plt.subplots(figsize=(11, max(3, 0.45 * len(rows) + 2)), layout="constrained")
    ax.errorbar(values, range(len(rows)), xerr=error, fmt="o", capsize=4)
    ax.set_yticks(range(len(rows)), labels)
    ax.set_xlabel(f"{metric} (median and full range of trials)")
    ax.invert_yaxis()
    fig.savefig(path, dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="+")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--plot", type=Path)
    parser.add_argument("--metric", default="goodput_mbps")
    args = parser.parse_args()
    rows = summarize(args.input)
    if not rows:
        raise SystemExit("no benchmark records to summarize")
    if args.csv:
        with args.csv.open("w", encoding="utf-8", newline="") as dest:
            writer = csv.DictWriter(dest, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    for r in rows:
        print(f"{r['transport']:8} {r['workload']:9} {r['message_bytes']:>6} B  flow {r['flow']}/{r['flows']}  "
              f"{r['metric']:23} {r['median']:9.3f}  [{r['minimum']:.3f}, {r['maximum']:.3f}]"
              f"  n={r['trials']}  cap={r['flight_bytes'] / 1024:g} KiB  "
              f"rate={r['update_hz']} Hz  {r['path']}")
    if args.plot:
        plot(rows, args.plot, args.metric)


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, ImportError) as error:
        raise SystemExit(f"bench/report.py: {error}") from error
