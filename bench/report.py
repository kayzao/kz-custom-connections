#!/usr/bin/env python3
"""Summarize independent JSONL trials and optionally plot their spread."""

import argparse
from collections import defaultdict
import csv
import json
from pathlib import Path
from statistics import median
import sys

from charts import HISTORY_LABELS, legacy_path, render, report_paths
from overview import CASE, VARIANT, render_overview


def metric_values(record):
    yield "goodput_mbps", record.get("bulk_goodput_mbps")
    yield "setup_ms", record["setup_ms"]
    yield "client_cpu_ms", record["client_cpu_ms"]
    yield "drain_ms", record.get("drain_ms")
    if record.get("bulk_queued"):
        yield "bulk_outstanding_peak_kib", record["bulk_outstanding_peak_bytes"] / 1024
    if diag := record.get("diagnostics"):
        yield "retained_peak_kib", diag["retained_peak_bytes"] / 1024
        for metric in ("reliable_frames_retransmitted", "flow_credit_ms", "congestion_window_ms",
                       "pacing_ms", "socket_ms"):
            yield metric, diag.get(metric)
        # Counters cover the offer interval while delivery counts include drain.
        if "udp_datagrams_sent" in diag and record.get("bulk_delivered_bytes"):
            yield "offer_dgrams_per_bulk_mib", diag["udp_datagrams_sent"] * 1024**2 / record["bulk_delivered_bytes"]
    yield "p99_rtt_ms", record["rtt"]["p99_ms"]
    for stage, stat in record.get("update_timing", {}).items():
        yield f"{stage}_p99_ms", stat["p99_ms"]
        yield f"{stage}_samples", stat["samples"]
    if record["updates_offered"]:
        yield "update_echo_samples", record["rtt"]["samples"]
        if "on_time_echoes" in record:
            yield "update_deadline_miss_pct", 100 * (1 - record["on_time_echoes"] / record["updates_offered"])
        yield "updates_missed_pct", 100 * record["updates_missed"] / record["updates_offered"]
        yield "updates_rejected_pct", 100 * record["updates_rejected"] / record["updates_offered"]
        yield "updates_delivered_pct", 100 * record["updates_delivered"] / record["updates_offered"]
        yield "update_echo_pct", 100 * record["rtt"]["samples"] / record["updates_offered"]


GROUP_FIELDS = ("path", "workload", "transport", "version", "revision", "build_type", "send_policy", "update_delivery",
                "message_bytes", "small_message_bytes", "update_hz", "duration_ms", "warmup_ms",
                "bulk_target_mbps", "load_status", "update_timing",
                "flight_bytes", "grace_ms", "client_host", "client_bind", "server_address",
                "server_description", "diagnostics", "sample_interval_ms", "flow", "flows")


def read_records(paths):
    failures = 0
    timeout_counts = {}
    records = []
    for path in paths:
        with path.open(encoding="utf-8") as source:
            for line in source:
                if not line.strip():
                    continue
                record = json.loads(line)
                timeouts = sum(attempt["status"] == "timeout" for attempt in record.get("attempts", []))
                if timeouts:
                    # Both competing flows carry the same attempted-trial history.
                    timeout_counts[record["trial_id"]] = (timeouts, record.get("status") == "ok")
                if record.get("status") == "failed":
                    failures += 1
                else:
                    records.append(record)
    # A competing pair is comparable only if both flows sustained the target.
    missed = {(r.get("run_id"), r["trial_id"]) for r in records
              if r["workload"] == "competing" and r.get("bulk_target_mbps")
              and not r.get("bulk_target_met")}
    for r in records:
        if (r.get("run_id"), r.get("trial_id")) in missed:
            r["pair_off_target"] = True
    if failures:
        print(f"{failures} failed trial(s) recorded in the input", file=sys.stderr)
    if timeout_counts:
        total = sum(count for count, _ in timeout_counts.values())
        recovered = sum(ok for _, ok in timeout_counts.values())
        print(f"{total} timeout attempt(s) across {len(timeout_counts)} trial(s), "
              f"{recovered} recovered on retry", file=sys.stderr)
    return records


def trial_settings(record):
    return {
        **{key: record.get(key) for key in GROUP_FIELDS},
        "version": record["library_version"],
        "revision": record["build_revision"],
        "send_policy": record.get("send_policy", "unspecified"),
        "update_delivery": record.get("update_delivery", "unreliable_unordered"),
        "message_bytes": record["small_message_bytes"] if record["workload"] == "baseline"
        else record["bulk_message_bytes"],
        "bulk_target_mbps": record.get("bulk_target_mbps", 0),
        "load_status": ("baseline" if record["workload"] == "baseline" else
                        "saturated" if not record.get("bulk_target_mbps") else
                        "matched" if record.get("bulk_target_met") and not record.get("pair_off_target")
                        else "off_target"),
        "update_timing": "update_timing" in record,
        "flight_bytes": record["bulk_flight_limit_bytes"],
        "diagnostics": bool(record.get("diagnostics")),
        "sample_interval_ms": record.get("sample_interval_ms", 0),
        "flow": record.get("flow", 1),
        "flows": record.get("flows", 1),
    }


def summarize(records):
    groups = defaultdict(list)
    for record in records:
        settings = trial_settings(record)
        group = tuple(settings[key] for key in GROUP_FIELDS)
        for metric, value in metric_values(record):
            if value is not None:
                groups[group + (metric,)].append(value)
    fields = GROUP_FIELDS + ("metric",)
    return [dict(zip(fields, key), trials=len(values), minimum=min(values), median=median(values),
                 maximum=max(values)) for key, values in sorted(groups.items(), key=lambda item: str(item[0]))]


def history_rows(records):
    for record in records:
        samples = record.get("samples", [])
        if not samples:
            continue
        for metric in HISTORY_LABELS:
            if metric in ("receipt_mbps", "outstanding_kib") and record["workload"] == "baseline":
                continue
            if any(point.get(metric) is not None for point in samples):
                yield {**trial_settings(record), "metric": metric, "samples": samples}


def overview_rows(records):
    for index, record in enumerate(records):
        settings = trial_settings(record)
        yield {
            **settings,
            "case": tuple(settings[key] for key in CASE),
            "variant": tuple(settings[key] for key in VARIANT),
            "trial_key": (record.get("run_id"), record.get("trial_id") or index),
            "metrics": dict(metric_values(record)),
            "samples": record.get("samples", []),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, nargs="+")
    parser.add_argument("--csv", type=Path)
    parser.add_argument("--plot", type=Path, help="Write one metric, with extra workload pages alongside it")
    parser.add_argument("--plots-dir", type=Path, help="Write a compact set of overview PNGs")
    parser.add_argument("--detail-plots-dir", type=Path, help="Write every metric and workload panel")
    parser.add_argument("--metric", default="p99_rtt_ms")
    args = parser.parse_args()
    records = read_records(args.input)
    rows = summarize(records)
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
              f"rate={r['update_hz']} Hz  {r['update_delivery']}  {r['load_status']} "
              f"target={r['bulk_target_mbps']} Mbps  timing={r['update_timing']}  {r['path']}")
    if args.plot:
        selected = [row for row in rows if row["metric"] == args.metric]
        if not selected:
            raise ValueError(f"no rows contain metric {args.metric}")
        render(selected, legacy_path(args.plot))
    if args.plots_dir:
        files, history_count = render_overview(list(overview_rows(records)), args.plots_dir)
        print(f"Wrote {len(files)} overview PNGs to {args.plots_dir}")
        if not history_count:
            print("Throughput timelines require at least one second of bulk samples. "
                  "Run with --sample-ms 250.")
    if args.detail_plots_dir:
        summary = render(rows, report_paths(args.detail_plots_dir, "summary"))
        history = render(list(history_rows(records)), report_paths(args.detail_plots_dir, "time"), history=True)
        print(f"Wrote {len(summary)} comparison and {len(history)} time-series PNGs to {args.detail_plots_dir}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, ImportError) as error:
        raise SystemExit(f"bench/report.py: {error}") from error
