#!/usr/bin/env python3
"""Plot the deterministic RTT step trace emitted by transport_rtt_step."""

import argparse
import csv
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("trace", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()

    with args.trace.open(encoding="utf-8", newline="") as source:
        rows = [{key: float(value) for key, value in row.items()} for row in csv.DictReader(source)]
    if not rows:
        parser.error("the RTT trace has no samples")

    ack_time = [row["ack_ms"] / 1000 for row in rows]
    step_times = [row["send_ms"] / 1000 for previous, row in zip(rows, rows[1:])
                  if row["path_rtt_ms"] != previous["path_rtt_ms"]]
    fig, (rtt, timing) = plt.subplots(2, 1, sharex=True, figsize=(10.5, 6.4), layout="constrained")
    fig.suptitle("RTT estimation after a simulated path delay increase", fontsize=17, fontweight="bold")
    rtt.plot(ack_time, [row["raw_rtt_ms"] for row in rows], label="Raw RTT sample", color="#1565A5")
    rtt.plot(ack_time, [row["adjusted_rtt_ms"] for row in rows], label="ACK-delay-adjusted sample",
             color="#087B69", linestyle="--")
    rtt.plot(ack_time, [row["smoothed_rtt_ms"] for row in rows], label="Smoothed RTT",
             color="#A53562", linewidth=2.5)
    timing.plot(ack_time, [row["base_pto_ms"] for row in rows], label="Base probe timeout",
                color="#7852A3", linewidth=2.5)
    timing.plot(ack_time, [row["rtt_variation_ms"] for row in rows], label="RTT variation", color="#AB4700")
    for axis in (rtt, timing):
        for step_time in step_times:
            axis.axvline(step_time, color="#667685", linestyle=":", linewidth=1.2, zorder=0)
        axis.set_ylim(bottom=0)
        axis.set_axisbelow(True)
        axis.grid(axis="y", color="#DCE3EB")
        axis.spines[["top", "right"]].set_visible(False)
        axis.legend(loc="upper left", frameon=False)

    rtt.set_ylabel("RTT (ms)")
    timing.set_ylabel("Time (ms)")
    timing.set_xlabel("Seconds since first send (dotted line marks the path RTT step)")
    fig.savefig(args.output, dpi=180, facecolor="white")
    plt.close(fig)


if __name__ == "__main__":
    main()
