"""Exercise the default matrix, per-peer timing and report grouping on loopback."""

import json
from pathlib import Path
import subprocess
import sys
import tempfile

from report import summarize, trial_settings


def run(path, *args):
    subprocess.run([sys.executable, Path(__file__).with_name("run.py"), "--binary", sys.argv[1],
                    "--output", path, "--duration-ms", "500", "--warmup-ms", "50",
                    "--grace-ms", "50", "--bulk-bytes", "4096", "--repeats", "1",
                    "--timeout-ms", "4000", *args], check=True)
    return [json.loads(line) for line in path.read_text().splitlines()]


with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    records = run(root / "mixed.jsonl", "--workload", "mixed", "--update-timing")
    assert len(records) == 4
    assert {(r["update_delivery"], r["bulk_target_mbps"]) for r in records} == {
        (delivery, rate) for delivery in ("unreliable_unordered", "unreliable_sequenced")
        for rate in (0, 20)}
    for r in records:
        assert r["update_hz"] == 60 and r["updates_offered"] == 30
        assert 0 <= r["on_time_echoes"] <= r["rtt"]["samples"] <= r["updates_delivered"]
        assert r["updates_queued"] + r["updates_missed"] + r["updates_rejected"] == 30
        timing = r["update_timing"]
        assert timing["scheduled_rtt"]["samples"] == r["rtt"]["samples"]
        for side in ("client", "server"):
            for stage in ("send_call", "queue_to_socket", "receive_to_ready", "ready_to_delivery"):
                stat = timing[f"{side}_{stage}"]
                assert stat["samples"] > 0 and stat["p99_ms"] >= 0
        if r["bulk_target_mbps"]:
            # No hard lower bound on throughput in a contended CI environment.
            assert 0 < r["bulk_queued_bytes"] <= 20 * 500 * 125 + 4096
            assert trial_settings(dict(r, bulk_target_met=False))["load_status"] == "off_target"
    assert len([row for row in summarize(records) if row["metric"] == "p99_rtt_ms"]) == 4

    pair = run(root / "pair.jsonl", "--workload", "competing", "--update-mode", "sequenced",
               "--bulk-mbps", "10", "--update-timing")
    assert len(pair) == 2
    for r in pair:
        assert r["update_timing"]["server_ready_to_delivery"]["samples"] == r["updates_delivered"] > 0

    plain = run(root / "plain.jsonl", "--workload", "mixed", "--bulk-mbps", "0", "--update-mode", "unordered")
    assert len(plain) == 1 and "update_timing" not in plain[0]
