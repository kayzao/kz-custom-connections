"""Compact comparisons and per-second receipt rates from benchmark trials."""

from collections import defaultdict
from statistics import mean, median

from charts import series_color, CONTEXT, group_items, load_caption

WORKLOADS = ("baseline", "bulk", "mixed", "competing")
VARIANT = ("transport", "version", "revision", "send_policy", "diagnostics", "update_delivery")
CASE = ("workload", "flight_bytes", "update_hz", "small_message_bytes", "message_bytes", "flows")
STYLES = ("-", "--", ":", "-.")


def variant_label(variant, variants):
    transport, version, revision, policy, diagnostics, update_delivery = variant
    peers = [item for item in variants if item[0] == transport]
    label = transport
    if len({item[1:4] for item in peers}) > 1:
        label += f" {version} {revision[:8]}"
        if len({item[3] for item in peers}) > 1:
            label += f" {policy}"
    if update_delivery == "unreliable_sequenced":
        label += " (sequenced)"
    if diagnostics:
        label += " (diag)"
    if update_delivery == "reliable_ordered":
        label += " (ordered updates)"
    return label


def size_label(size):
    return f"{size / 1024:g} KiB" if size >= 1024 else f"{size} B"


def trials(rows):
    groups = group_items(rows, ("trial_key",))
    for _, flow_rows in groups:
        expected = flow_rows[0]["flows"]
        if len({row["flow"] for row in flow_rows}) == expected:
            yield flow_rows


def case_metrics(rows):
    """Give each trial an equal vote, averaging available flow values within it."""
    results = {}
    for (case, variant), group in group_items(rows, ("case", "variant")):
        trial_metrics = defaultdict(list)
        for flow_rows in trials(group):
            for metric in flow_rows[0]["metrics"]:
                values = [row["metrics"].get(metric) for row in flow_rows]
                if all(value is not None for value in values):
                    trial_metrics[metric].append(mean(values))
        results[case, variant] = {key: median(values) for key, values in trial_metrics.items()}
    return results


def receipt_seconds(samples):
    """Integrate sampled receipt rates over fully covered one-second bins."""
    bins = defaultdict(float)
    previous = 0.0
    for sample in samples:
        end = sample["elapsed_ms"] / 1000
        rate = sample.get("receipt_mbps")
        if rate is None or end <= previous:
            break
        for second in range(int(previous), int(end) + 1):
            overlap = min(end, second + 1) - max(previous, second)
            if overlap > 0:
                bins[second + 1] += rate * overlap
        previous = end
    return {second: bins[second] for second in range(1, int(previous) + 1)}


def receipt_medians(rows):
    by_second = defaultdict(list)
    for flow_rows in trials(rows):
        flows = [receipt_seconds(row["samples"]) for row in flow_rows]
        common = set(flows[0]).intersection(*flows[1:])
        for second in common:
            by_second[second].append(mean(flow[second] for flow in flows))
    return {second: median(values) for second, values in sorted(by_second.items())}


def endpoints(values):
    values = sorted(set(values))
    return values if len(values) < 3 else [values[0], values[-1]]


def selected_case(cases, workload):
    # Prefer a case shared by the most backends, then the largest cap and message.
    coverage = defaultdict(set)
    for case, variant in cases:
        if case[0] == workload:
            coverage[case].add(variant[0])
    return max(coverage, key=lambda case: (len(coverage[case]), case[1], case[4], -case[2], -case[3]),
               default=None)


def case_caption(case):
    workload, cap, hz, small, size, _ = case
    title = f"{workload.title()} · {size_label(size)}"
    if workload != "baseline":
        title += f" · {size_label(cap)} cap"
    if workload in ("mixed", "competing"):
        title += f" · {hz} Hz / {small} B"
    return title


def make_grid(plt, count, title, note, columns=2, with_key=False):
    columns = min(columns, count)
    height = (count + columns - 1) // columns
    fig = plt.figure(figsize=(6.1 * columns, 2.65 * height + 1.55), layout="constrained")
    ratios = ([0.18] if with_key else []) + [1] * height
    grid = fig.add_gridspec(len(ratios), columns, height_ratios=ratios)
    key_ax = fig.add_subplot(grid[0, :]) if with_key else None
    if key_ax is not None:
        key_ax.set_axis_off()
    fig.suptitle(title, fontsize=17, fontweight="bold")
    fig.supxlabel(note, fontsize=9, color="#475569")
    panels = [fig.add_subplot(grid[row + with_key, column])
              for row in range(height) for column in range(columns)]
    for ax in panels[:count]:
        ax.set_axisbelow(True)
        ax.grid(axis="y", color="#dce3eb", linewidth=0.8)
        ax.spines[["top", "right"]].set_visible(False)
        ax.tick_params(labelsize=9)
    for ax in panels[count:]:
        ax.set_visible(False)
    return fig, panels, key_ax


def save(plt, fig, path):
    fig.savefig(path, dpi=145, facecolor="white")
    plt.close(fig)
    return path


def draw_bars(ax, values, variants, metric):
    plotted = [(v, values.get(v, {}).get(metric)) for v in variants]
    plotted = [(v, value) for v, value in plotted if value is not None]
    ax.bar(range(len(plotted)), [value for _, value in plotted], width=0.58,
           color=[series_color(v[0], v[5]) for v, _ in plotted])
    ax.set_xticks(range(len(plotted)), [variant_label(v, variants) for v, _ in plotted], fontsize=8)


def draw_sweep(ax, results, variants, metric, workload, cap, hz_values, update_size):
    possible = {case[4] for case, _ in results
                if case[0] == workload and case[1] == cap and case[2] in hz_values and case[3] == update_size}
    sizes = sorted(possible)
    for variant in variants:
        for rate_index, hz in enumerate(hz_values):
            values = {case[4]: metrics.get(metric) for (case, v), metrics in results.items()
                      if v == variant and case[:4] == (workload, cap, hz, update_size)}
            if any(value is not None for value in values.values()):
                ax.plot(range(len(sizes)), [values.get(size) for size in sizes],
                        linestyle=STYLES[rate_index], marker="o", markersize=4,
                        color=series_color(variant[0], variant[5]), alpha=0.9,
                        label=variant_label(variant, variants),
                        markerfacecolor="white" if variant[4] else series_color(variant[0], variant[5]))
    ax.set_xticks(range(len(sizes)), [size_label(size) for size in sizes])
    ax.set_title(f"{workload.title()} · {size_label(cap)} cap", loc="left", fontsize=10)


def legend(key_ax, axes):
    entries = {}
    for ax in axes:
        handles, labels = ax.get_legend_handles_labels()
        for handle, label in zip(handles, labels):
            entries.setdefault(label, handle)
    if entries:
        key_ax.legend(entries.values(), entries.keys(), loc="center",
                      ncols=min(4, len(entries)), fontsize=9, frameon=False)


def sweep_chart(plt, results, variants, metric, title, note, directory, filename):
    cases = [case for (case, _), values in results.items() if metric in values]
    panels = [(workload, cap) for workload in WORKLOADS if workload != "baseline"
              for cap in endpoints(case[1] for case in cases if case[0] == workload)]
    baseline = selected_case(((case, v) for (case, v), values in results.items() if metric in values), "baseline")
    if not panels and baseline is None:
        return None

    rates = endpoints(case[2] for case in cases if case[0] in ("mixed", "competing"))
    update_sizes = [case[3] for case in cases if case[0] in ("mixed", "competing")]
    update_size = min(update_sizes, default=0)
    note += "\nMedian across trials. Competing flows are averaged within each trial."
    if rates:
        note += f"\n{update_size} B updates · solid {rates[0]} Hz"
        if len(rates) > 1:
            note += f" · dashed {rates[1]} Hz"

    fig, axes, key_ax = make_grid(plt, len(panels) + bool(baseline), title, note, with_key=bool(panels))
    panel_axes = axes
    if baseline is not None:
        ax = axes[0]
        values = {v: metrics for (case, v), metrics in results.items() if case == baseline}
        draw_bars(ax, values, variants, metric)
        ax.set_title(case_caption(baseline), loc="left", fontsize=10)
        panel_axes = axes[1:]
    scale = max((values[metric] for (case, _), values in results.items()
                 if case[0] != "baseline" and metric in values), default=0)
    for ax, (workload, cap) in zip(panel_axes, panels):
        actual = [case for case in cases if case[:2] == (workload, cap)]
        hz_values = rates if workload in ("mixed", "competing") else [actual[0][2]]
        small = update_size if workload in ("mixed", "competing") else actual[0][3]
        draw_sweep(ax, results, variants, metric, workload, cap, hz_values, small)
        if metric == "updates_delivered_pct":
            floor = min(values[metric] for values in results.values() if metric in values)
            ax.set_ylim(max(0, min(99.95, floor - (100 - floor) * 0.15)), 100.01)
        elif scale > 0:
            ax.set_ylim(0, 1.12 * scale)
    if key_ax is not None:
        legend(key_ax, axes)
    return save(plt, fig, directory / filename)


def bars_chart(plt, results, variants, sections, title, note, directory, filename):
    if not sections:
        return None
    fig, axes, _ = make_grid(plt, len(sections), title, note)
    for ax, (case, metric, label) in zip(axes, sections):
        values = {v: metrics for (key, v), metrics in results.items() if case == key}
        draw_bars(ax, values, variants, metric)
        ax.set_title(f"{label}\n{case_caption(case)}", loc="left", fontsize=10)
    return save(plt, fig, directory / filename)


def time_chart(plt, rows, variants, note, directory):
    groups = {(case, variant): receipt_medians(items)
              for (case, variant), items in group_items(rows, ("case", "variant"))
              if case[0] != "baseline"}
    groups = {key: rates for key, rates in groups.items() if rates}
    cases = [case for workload in WORKLOADS if (case := selected_case(groups, workload))]
    if not cases:
        return None
    fig, axes, key_ax = make_grid(plt, len(cases), "Median bulk receipt rate by second (Mbps)",
                          note + "\nUses complete 1 s bins estimated from receipt intervals at the client.\n"
                          "One value per trial per bin. Competing flows are averaged before taking the median.",
                          columns=3, with_key=True)
    selected_rates = [rates for (case, _), rates in groups.items() if case in cases]
    last = max(second for rates in selected_rates for second in rates)
    ceiling = max(value for rates in selected_rates for value in rates.values())
    for ax, case in zip(axes, cases):
        for i, variant in enumerate(variants):
            if rates := groups.get((case, variant)):
                ax.plot(list(rates), list(rates.values()), marker="o",
                        color=series_color(variant[0], variant[5]), linestyle=STYLES[(i // 4) % len(STYLES)],
                        label=variant_label(variant, variants))
        ax.set_title(case_caption(case), loc="left", fontsize=10)
        ax.set_xlabel("Second since measurement started")
        ax.set_ylim(0, max(1, ceiling * 1.10))
        if last <= 12:
            ax.set_xticks(range(1, last + 1))
    legend(key_ax, axes)
    return save(plt, fig, directory / "05-goodput-over-time.png")


def render_overview(rows, directory):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    files = []
    history_count = 0
    contexts = group_items(rows, CONTEXT)
    for index, (_, items) in enumerate(contexts, 1):
        target = directory if len(contexts) == 1 else directory / f"context-{index:02}"
        target.mkdir(parents=True, exist_ok=True)
        first = items[0]
        note = f"{first['path']} · {first['build_type']} · {first['duration_ms'] / 1000:g} s measured"
        note += " · " + load_caption(first)
        results = case_metrics(items)
        variants = sorted({variant for _, variant in results})
        for metric, title, filename in (
            ("goodput_mbps", "Bulk goodput (Mbps)", "01-goodput.png"),
            ("p99_rtt_ms", "Tail echo latency (p99, ms)", "02-latency.png"),
            ("updates_delivered_pct", "Updates delivered (% scheduled)", "03-update-delivery.png"),
        ):
            if path := sweep_chart(plt, results, variants, metric, title, note, target, filename):
                files.append(path)

        cases = {workload: selected_case(results, workload) for workload in WORKLOADS}
        sections = [(case, "client_cpu_ms", "Client process CPU time (ms)") for case in cases.values() if case]
        if cases["baseline"]:
            sections.insert(0, (cases["baseline"], "setup_ms", "Connection setup (ms)"))
        if path := bars_chart(plt, results, variants, sections, "Connection setup and client CPU", note, target,
                              "04-client-cost.png"):
            files.append(path)

        if path := time_chart(plt, items, variants, note, target):
            files.append(path)
            history_count += 1

        diagnostic_cases = {(case, v): values for (case, v), values in results.items()
                            if "retained_peak_kib" in values}
        case = next((case for w in ("mixed", "competing", "bulk", "baseline")
                     if (case := selected_case(diagnostic_cases, w))), None)
        if case is not None:
            metrics = (("retained_peak_kib", "Peak retained sender payload (KiB)"),
                       ("reliable_frames_retransmitted", "Reliable frames retransmitted"),
                       ("offer_dgrams_per_bulk_mib", "Datagrams per delivered bulk MiB"),
                       ("pacing_ms", "Sampled pacing wait (ms)"),
                       ("congestion_window_ms", "Sampled congestion window wait (ms)"),
                       ("flow_credit_ms", "Sampled flow credit wait (ms)"),
                       ("socket_ms", "Sampled socket wait (ms)"))
            sections = [(case, metric, label) for metric, label in metrics if any(
                metric in values for (key, _), values in diagnostic_cases.items() if key == case)]
            if path := bars_chart(plt, diagnostic_cases, variants, sections, "Custom sender diagnostics", note,
                                  target, "06-sender-diagnostics.png"):
                files.append(path)
    return files, history_count
