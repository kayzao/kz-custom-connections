"""Render bounded groups of benchmark comparisons as image files."""

from collections import defaultdict
from math import ceil

SUMMARY_LABELS = {
    "goodput_mbps": "Bulk goodput (Mbps)",
    "p99_rtt_ms": "p99 echo RTT (ms)",
    "setup_ms": "Connection setup (ms)",
    "client_cpu_ms": "Client process CPU time (ms)",
    "drain_ms": "Drain and reporting time (ms)",
    "bulk_outstanding_peak_kib": "Peak outstanding bulk (KiB)",
    "updates_delivered_pct": "Updates delivered (% offered)",
    "update_echo_pct": "Echoes received (% offered)",
    "updates_missed_pct": "Updates missed by scheduler (% offered)",
    "updates_rejected_pct": "Updates refused locally (% offered)",
    "offer_dgrams_per_bulk_mib": "Sender datagrams per delivered bulk MiB",
    "retained_peak_kib": "Peak retained sender payload (KiB)",
    "reliable_frames_retransmitted": "Reliable frames retransmitted",
    "flow_credit_ms": "Flow credit wait (sampled ms)",
    "congestion_window_ms": "Congestion window wait (sampled ms)",
    "pacing_ms": "Pacing wait (sampled ms)",
    "socket_ms": "Socket wait (sampled ms)",
}

HISTORY_LABELS = {
    "receipt_mbps": "Bulk receipt rate at client (Mbps)",
    "p99_rtt_ms": "Interval p99 echo RTT (ms)",
    "outstanding_kib": "Outstanding bulk (KiB)",
    "retained_kib": "Retained sender payload (KiB)",
    "datagrams_sent": "Datagrams submitted (cumulative)",
    "retransmitted_frames": "Reliable frames retransmitted (cumulative)",
}

CONTEXT = ("path", "client_host", "client_bind", "server_address", "server_description",
           "bulk_target_mbps", "load_status", "update_timing",
           "build_type", "duration_ms", "warmup_ms", "grace_ms", "sample_interval_ms")
COLORS = {"custom": "#1565A5", "tcp": "#A53562", "enet": "#AB4700", "gns": "#16755A", "quic": "#7852A3"}
PANELS_PER_PAGE = 6


def series_color(transport, delivery):
    return "#009BA0" if delivery == "unreliable_sequenced" else COLORS.get(transport, "#475569")


def group_items(items, fields):
    groups = defaultdict(list)
    for row in items:
        groups[tuple(row.get(key) for key in fields)].append(row)
    return sorted(groups.items(), key=lambda group: str(group[0]))


def load_caption(row):
    status = row["load_status"]
    if row["bulk_target_mbps"]:
        status += f" {row['bulk_target_mbps']} Mbps/flow"
    return status + (" · timed" if row["update_timing"] else "")


def panel_title(row):
    size = row["message_bytes"]
    label = f"{size // 1024} KiB" if size % 1024 == 0 else f"{size} B"
    if row["workload"] != "baseline":
        label += f"  ·  {row['flight_bytes'] / 1024:g} KiB cap"
    if row["workload"] in ("competing", "mixed"):
        label += f"  ·  {row['update_hz']} Hz / {row['small_message_bytes']} B updates"
    if row["flows"] > 1:
        label += f"  ·  flow {row['flow']}/{row['flows']}"
    return f"{row['workload'].title()}  ·  {label}"


def backend_label(row, versions):
    name = row["transport"]
    if len(versions[name]) > 1:
        name = f"{name} {row['version']}\n{row['revision'][:8]}"
        if len({variant[2] for variant in versions[row["transport"]]}) > 1:
            name += f"\n{row['send_policy']}"
    if row["update_delivery"] == "unreliable_sequenced":
        name += " (sequenced)"
    if row["diagnostics"]:
        name += " (diag)"
    if row["update_delivery"] == "reliable_ordered" and row["workload"] in ("mixed", "competing"):
        name += " (ordered updates)"
    return name


def draw_summary(ax, rows, versions, _):
    for i, row in enumerate(rows):
        center = row["median"]
        ax.errorbar(i, center, yerr=[[center - row["minimum"]], [row["maximum"] - center]],
                    fmt="o", capsize=4, markersize=6, color=series_color(row["transport"], row["update_delivery"]))
    ax.set_xticks(range(len(rows)), [backend_label(row, versions) for row in rows], fontsize=8)
    ax.set_xlim(-0.55, len(rows) - 0.45)


def draw_history(ax, rows, versions, metric):
    labeled = set()
    for row in rows:
        label = backend_label(row, versions).replace("\n", " ")
        points = row["samples"]
        ax.plot([point["elapsed_ms"] / 1000 for point in points],
                [point.get(metric) for point in points],
                label=label if label not in labeled else "_nolegend_",
                color=series_color(row["transport"], row["update_delivery"]), alpha=0.65, marker=".", linewidth=1.3)
        labeled.add(label)
    ax.set_xlabel("Seconds since measurement started", fontsize=9)
    ax.legend(frameon=False, fontsize=8, ncols=2)


def render(rows, target, history=False):
    """Write one metric per page, with up to six short panels."""
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    files = []
    for (metric, workload), workload_rows in group_items(rows, ("metric", "workload") if history else ("metric", "report_scope")):
        for context_index, (_, context_rows) in enumerate(group_items(workload_rows, CONTEXT), 1):
            versions = defaultdict(set)
            for row in context_rows:
                versions[row["transport"]].add((row["version"], row["revision"], row["send_policy"]))
            values = (point.get(metric) for row in context_rows for point in row["samples"]) if history else (
                row["maximum"] for row in context_rows)
            maximum = max((value for value in values if value is not None), default=0) or 1
            limits = (-2, 104) if metric.endswith("_pct") else (-maximum * 0.025, maximum * 1.12)
            panels = group_items(context_rows, ("workload", "message_bytes", "small_message_bytes", "flight_bytes",
                                                "update_hz", "flows", "flow"))
            for start in range(0, len(panels), PANELS_PER_PAGE):
                page = panels[start:start + PANELS_PER_PAGE]
                columns = min(2, len(page))
                height = ceil(len(page) / columns)
                fig, axes = plt.subplots(height, columns, figsize=(5.9 * columns, 3.0 * height + 1.05),
                                         squeeze=False, layout="constrained")
                labels = HISTORY_LABELS if history else SUMMARY_LABELS
                title = labels.get(metric, metric)
                fig.suptitle(f"{title}  ·  {workload}" if workload else title, fontsize=16, fontweight="bold")
                first = context_rows[0]
                subtitle = f"{first['path']}  ·  {first['build_type']}  ·  {first['duration_ms'] / 1000:g} s measured"
                subtitle += " · " + load_caption(first)
                if history:
                    subtitle += f"  ·  ~{first['sample_interval_ms']} ms intervals"
                note = "Each line is a trial" if history else "Dots are medians, whiskers show the full range"
                if any(row["diagnostics"] for row in context_rows):
                    note += "  ·  (diag) enables sender counters"
                fig.supxlabel(f"{subtitle}\n{note}", fontsize=9, color="#475569")
                for ax, (_, items) in zip(axes.flat, page):
                    ax.set_title(panel_title(items[0]), loc="left", fontsize=10)
                    ax.set_axisbelow(True)
                    ax.grid(axis="y", color="#dce3eb", linewidth=0.8)
                    ax.spines[["top", "right"]].set_visible(False)
                    ax.tick_params(labelsize=9)
                    ax.set_ylim(*limits)
                    draw = draw_history if history else draw_summary
                    draw(ax, items, versions, metric)
                for ax in list(axes.flat)[len(page):]:
                    ax.set_visible(False)
                path = target(metric, workload or "workloads", context_index, start // PANELS_PER_PAGE + 1, len(files))
                fig.savefig(path, dpi=155, facecolor="white")
                plt.close(fig)
                files.append(path)
    return files


def report_paths(directory, kind):
    directory.mkdir(parents=True, exist_ok=True)

    def path(metric, workload, context, page, _):
        return directory / f"{kind}-{metric}-{workload}-{context:02}-{page:02}.png"

    return path


def legacy_path(path):
    def output(_, __, ___, ____, i):
        return path if i == 0 else path.with_stem(f"{path.stem}-{i + 1:02}")
    return output
