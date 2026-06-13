"""
Thesis benchmark visualization.

Reads results from results/kafka/thesis_* and results/spark/thesis_* and
generates matplotlib figures saved to results/figures/.

Usage:
    uv run python bm_kafka_spark/viz_results.py
    uv run python bm_kafka_spark/viz_results.py --prefix thesis_  # custom prefix
"""
import argparse
import csv
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches
import numpy as np

RESULTS_KAFKA = Path(__file__).parent.parent / "results" / "kafka"
RESULTS_SPARK = Path(__file__).parent.parent / "results" / "spark"
FIGURES_DIR   = Path(__file__).parent.parent / "results" / "figures"
FIGURES_DIR.mkdir(parents=True, exist_ok=True)

# ── helpers ──────────────────────────────────────────────────────────────────

def read_csv(path: Path) -> dict:
    with open(path) as f:
        rows = list(csv.DictReader(f))
    return rows[0] if rows else {}

def fv(d: dict, key: str, default=0.0) -> float:
    v = d.get(key)
    if v is None or v == "" or v == "None":
        return default
    try:
        return float(v)
    except (ValueError, TypeError):
        return default

THESIS_PALETTE = {
    "kafka":    "#2196F3",
    "spark":    "#FF9800",
    "doris":    "#4CAF50",
    "e2e":      "#F44336",
    "p50":      "#66BB6A",
    "p99":      "#EF5350",
    "p999":     "#AB47BC",
    "input":    "#42A5F5",
    "proc":     "#FF7043",
}

def savefig(fig, name: str):
    path = FIGURES_DIR / name
    fig.savefig(path, dpi=150, bbox_inches="tight")
    print(f"  saved → {path}")
    plt.close(fig)


# ── Figure 1: Kafka throughput + latency (merged) ────────────────────────────

def fig_kafka_perf_throughput(prefix: str):
    configs = [
        (f"{prefix}kf_perf_10k_300b",       "10k rps\n(controlled)"),
        (f"{prefix}kf_perf_50k_300b",        "50k rps\n(controlled)"),
        (f"{prefix}kf_perf_unlimited_300b",  "Unlimited\n(peak)"),
    ]
    labels, rps_vals, p50s, p99s, p999s = [], [], [], [], []
    for run_id, label in configs:
        p = RESULTS_KAFKA / f"{run_id}.csv"
        if not p.exists():
            print(f"  [skip] {p.name} not found")
            continue
        d = read_csv(p)
        labels.append(label)
        rps_vals.append(fv(d, "actual_rps") / 1000)
        p50s.append(fv(d, "lat_p50_ms"))
        p99s.append(fv(d, "lat_p99_ms"))
        p999s.append(fv(d, "lat_p999_ms"))

    if not labels:
        print("  [fig1] no data")
        return

    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    fig.suptitle(
        "Kafka Broker: Throughput & Producer Latency (300B payloads, acks=1)",
        fontsize=13,
    )

    x = np.arange(len(labels))

    # Left: throughput
    ax = axes[0]
    bars = ax.bar(x, rps_vals, color=THESIS_PALETTE["kafka"], width=0.5, edgecolor="white")
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("Throughput (k msg/s)")
    ax.set_title("Throughput — thesis target: 3 k msg/s\n(3,000 vehicles × 1 Hz)")
    ax.bar_label(bars, fmt="%.1f k", padding=3, fontsize=9)
    ax.set_ylim(0, max(rps_vals) * 1.3)
    # Annotate thesis target line
    ax.axhline(3, color="red", linewidth=1.2, linestyle="--")
    ax.text(len(labels) - 0.5, 3.5, "thesis target (3k)", color="red", fontsize=8, ha="right")

    # Right: latency p50 / p99 / p99.9
    ax = axes[1]
    w = 0.25
    b1 = ax.bar(x - w, p50s,  w, label="p50",   color=THESIS_PALETTE["p50"],  edgecolor="white")
    b2 = ax.bar(x,     p99s,  w, label="p99",   color=THESIS_PALETTE["p99"],  edgecolor="white")
    b3 = ax.bar(x + w, p999s, w, label="p99.9", color=THESIS_PALETTE["p999"], edgecolor="white")
    ax.bar_label(b1, fmt="%.0f ms", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.0f ms", fontsize=8, padding=2)
    ax.bar_label(b3, fmt="%.0f ms", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("Latency (ms)")
    ax.set_title("Producer End-to-End Latency (p50 / p99 / p99.9)")
    ax.legend()
    ax.set_ylim(0, max(p999s) * 1.3)

    fig.tight_layout()
    savefig(fig, "fig1_kafka_perf_throughput.png")


def fig_kafka_perf_latency(prefix: str):
    pass  # merged into fig_kafka_perf_throughput


# ── Figure 3: Kafka realistic pipeline rate ───────────────────────────────────

def fig_kafka_realistic(prefix: str):
    # Order: 3k, 10k, 30k (medium unlimited ≈ saturation), large unlimited (saturation)
    configs = [
        (f"{prefix}kf_large_3k",         "Large\n3k rps",        3_000),
        (f"{prefix}kf_large_10k",         "Large\n10k rps",       10_000),
        (f"{prefix}kf_medium_10k",        "Medium\n10k rps",      10_000),
        (f"{prefix}kf_medium_50k",        "Medium\n50k rps",      50_000),
        (f"{prefix}kf_medium_unlimited",  "Medium\nUnlimited",    0),
        (f"{prefix}kf_large_unlimited",   "Large\nUnlimited",     0),
    ]
    labels, rps_vals, lat50s, lat99s, targets = [], [], [], [], []
    for run_id, label, target in configs:
        p = RESULTS_KAFKA / f"{run_id}.csv"
        if not p.exists():
            print(f"  [skip] {p.name}"); continue
        d = read_csv(p)
        labels.append(label)
        rps_vals.append(fv(d, "actual_rps"))
        lat50s.append(fv(d, "lat_p50_ms"))
        lat99s.append(fv(d, "lat_p99_ms"))
        targets.append(target)

    if not labels:
        print("  [fig3] no data"); return

    # Color: blue for controlled rates, orange for unlimited (saturation)
    colors = []
    for t in targets:
        colors.append("#FF7043" if t == 0 else THESIS_PALETTE["kafka"])

    fig, axes = plt.subplots(1, 2, figsize=(13, 4))
    fig.suptitle("Kafka Realistic Load: Real UFMS GPS Data (CSV → Kafka, 12 threads)", fontsize=13)

    x = np.arange(len(labels))
    ax = axes[0]
    bars = ax.bar(x, [r / 1000 for r in rps_vals], color=colors, width=0.5, edgecolor="white")
    ax.set_xticks(x); ax.set_xticklabels(labels, fontsize=8)
    ax.set_ylabel("Throughput (k msg/s)")
    ax.set_title("Effective Throughput\n(orange = unlimited / saturation point)")
    for bar, v in zip(bars, rps_vals):
        ax.text(bar.get_x() + bar.get_width()/2, bar.get_height() + 0.3,
                f"{v/1000:.1f}k", ha="center", va="bottom", fontsize=8)
    ax.axhline(3, color="red", linewidth=1.2, linestyle="--")
    ax.text(len(labels) - 0.5, 3.4, "thesis target (3k)", color="red", fontsize=8, ha="right")
    ax.set_ylim(0, max(rps_vals) / 1000 * 1.35)

    ax = axes[1]
    w = 0.3
    b1 = ax.bar(x - w/2, lat50s, w, label="p50", color=THESIS_PALETTE["p50"], edgecolor="white")
    b2 = ax.bar(x + w/2, lat99s, w, label="p99", color=THESIS_PALETTE["p99"], edgecolor="white")
    ax.bar_label(b1, fmt="%.0fms", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.0fms", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels, fontsize=8)
    ax.set_ylabel("Consumer-side Latency (ms)")
    ax.set_title("End-to-End Consumer Latency (p50 / p99)")
    ax.legend()
    ax.set_ylim(0, max(lat99s) * 1.4)

    fig.tight_layout()
    savefig(fig, "fig3_kafka_realistic.png")


# ── Figure 4: Spark no-sink throughput ───────────────────────────────────────

def fig_spark_nosink_throughput(prefix: str):
    rates = [3000, 10000, 20000]
    labels = ["3k rps", "10k rps", "20k rps"]
    inp_vals, proc_vals, dur50s, dur99s = [], [], [], []

    for rate in rates:
        run_id_t1s = f"{prefix}sp_nosink_{rate // 1000}k_t1s"
        run_id = run_id_t1s if (RESULTS_SPARK / run_id_t1s / "summary.csv").exists() \
                 else f"{prefix}sp_nosink_{rate // 1000}k"
        p = RESULTS_SPARK / run_id / "summary.csv"
        if not p.exists():
            print(f"  [skip] {p}"); inp_vals.append(0); proc_vals.append(0); dur50s.append(0); dur99s.append(0); continue
        d = read_csv(p)
        inp_vals.append(fv(d, "avg_input_rps") / 1000)
        proc_vals.append(fv(d, "avg_processed_rps") / 1000)
        dur50s.append(fv(d, "batch_dur_p50_ms"))
        dur99s.append(fv(d, "batch_dur_p99_ms"))

    if all(v == 0 for v in inp_vals):
        print("  [fig4] no data"); return

    fig, axes = plt.subplots(1, 2, figsize=(11, 4))
    fig.suptitle("Spark Structured Streaming: No-Sink Mode (medium slice, 21 cores)", fontsize=13)

    x = np.arange(len(labels))
    w = 0.35
    ax = axes[0]
    b1 = ax.bar(x - w/2, inp_vals,  w, label="Input rps",     color=THESIS_PALETTE["input"],  edgecolor="white")
    b2 = ax.bar(x + w/2, proc_vals, w, label="Processed rps", color=THESIS_PALETTE["proc"],   edgecolor="white")
    ax.bar_label(b1, fmt="%.1fk", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.1fk", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("k rows/s")
    ax.set_title("Input vs Processed Throughput")
    ax.legend()
    ax.set_ylim(0, max(proc_vals) * 1.3)

    ax = axes[1]
    b1 = ax.bar(x - w/2, dur50s, w, label="p50", color=THESIS_PALETTE["p50"], edgecolor="white")
    b2 = ax.bar(x + w/2, dur99s, w, label="p99", color=THESIS_PALETTE["p99"], edgecolor="white")
    ax.bar_label(b1, fmt="%.0f", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.0f", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("Duration (ms)")
    ax.set_title("Micro-Batch Duration (p50 / p99)")
    ax.legend()
    ax.set_ylim(0, max(dur99s) * 1.3)

    fig.tight_layout()
    savefig(fig, "fig4_spark_nosink_throughput.png")


# ── Figure 5: E2E latency decomposition (stacked) ────────────────────────────

def fig_spark_e2e_latency(prefix: str):
    # Prefer t1s runs; fall back to 10s-trigger if t1s not yet available
    def _e2e_run(rate_k):
        t1s = f"{prefix}sp_e2e_{rate_k}k_t1s"
        if (RESULTS_SPARK / t1s / "summary.csv").exists():
            return t1s, f"{rate_k}k\n(1s trigger)"
        return f"{prefix}sp_e2e_{rate_k}k", f"{rate_k}k\n(10s trigger)"

    run_configs = [_e2e_run(r) for r in [3, 10, 20]]

    kafka_wait, add_batch, doris_write, e2e99s, xlabels = [], [], [], [], []

    for run_id, label in run_configs:
        p = RESULTS_SPARK / run_id / "summary.csv"
        if not p.exists():
            print(f"  [skip] {p}"); continue
        d = read_csv(p)
        trigger_ms = fv(d, "trigger_s", 10) * 1000
        batch_dur  = fv(d, "batch_dur_p50_ms")
        kw = max(trigger_ms - batch_dur, 0)
        kafka_wait.append(kw / 1000)
        add_batch.append(fv(d, "add_batch_p50_ms") / 1000)
        doris_write.append(fv(d, "doris_write_p50_ms") / 1000)
        e2e99s.append(fv(d, "e2e_lat_p99_ms") / 1000)
        xlabels.append(label)

    if not xlabels:
        print("  [fig5] no data"); return

    fig, axes = plt.subplots(1, 2, figsize=(14, 5))
    any_t1s = any("1s trigger" in lbl for lbl in xlabels) if 'xlabels' in dir() else False
    trigger_note = "1s trigger" if any("t1s" in rc[0] for rc in run_configs) else "10s trigger"
    fig.suptitle(f"E2E Latency Decomposition: Kafka → Spark → Doris\n"
                 f"(left = p50 budget breakdown [{trigger_note}]; right = p99 SLA vs 2 s target)",
                 fontsize=12)

    x = np.arange(len(xlabels))
    w = 0.5

    # ── Left: stacked decomposition ──
    ax = axes[0]
    ax.bar(x, kafka_wait,  w, label="Kafka queue wait (trigger idle)", color="#42A5F5",               edgecolor="white")
    ax.bar(x, add_batch,   w, bottom=kafka_wait,                       label="Spark processing",       color=THESIS_PALETTE["spark"], edgecolor="white")
    ax.bar(x, doris_write, w, bottom=[kw + ab for kw, ab in zip(kafka_wait, add_batch)],
           label="Doris write", color=THESIS_PALETTE["doris"], edgecolor="white")

    for i, (kw, ab, dw) in enumerate(zip(kafka_wait, add_batch, doris_write)):
        total = kw + ab + dw
        if kw > 0.3:
            ax.text(i, kw / 2,            f"{kw:.1f}s", ha="center", va="center", fontsize=8, color="white", fontweight="bold")
        ax.text(i, kw + ab / 2,           f"{ab:.1f}s", ha="center", va="center", fontsize=8, color="white", fontweight="bold")
        if dw > 0.1:
            ax.text(i, kw + ab + dw / 2,  f"{dw:.1f}s", ha="center", va="center", fontsize=8, color="white", fontweight="bold")
        ax.text(i, total + 0.15, f"{total:.1f}s", ha="center", va="bottom", fontsize=9, fontweight="bold")

    ax.set_xticks(x); ax.set_xticklabels(xlabels, fontsize=9)
    ax.set_ylabel("Latency (s)")
    ax.set_title("Latency Budget per Trigger Cycle (p50)\n10s trigger: idle wait dominates; 1s trigger: processing dominates")
    ax.legend(loc="upper left", fontsize=8)
    max_stack = max(kw + ab + dw for kw, ab, dw in zip(kafka_wait, add_batch, doris_write))
    ax.set_ylim(0, max_stack * 1.3)

    # ── Right: p99 e2e bars + 2s target ──
    ax = axes[1]
    # Color 1s-trigger bar differently to highlight it
    bar_colors = [THESIS_PALETTE["e2e"]] * (len(xlabels) - 1) + ["#7B1FA2"]
    if len(bar_colors) != len(xlabels):
        bar_colors = [THESIS_PALETTE["e2e"]] * len(xlabels)
    bars = ax.bar(x, e2e99s, color=bar_colors, width=w, edgecolor="white")
    ax.bar_label(bars, fmt="%.1fs", fontsize=9, padding=3)
    ax.axhline(2, color="red", linewidth=1.5, linestyle="--")
    ax.text(len(xlabels) - 0.5, 2.25, "thesis target p99 < 2 s", color="red", fontsize=9, ha="right")
    ax.set_xticks(x); ax.set_xticklabels(xlabels, fontsize=9)
    ax.set_ylabel("E2E Latency p99 (s)")
    ax.set_title("E2E p99 (emit → Doris write)\n1s trigger (purple) vs 10s trigger (red)")
    ax.set_ylim(0, max(e2e99s + [2.5]) * 1.3)

    fig.tight_layout()
    savefig(fig, "fig5_spark_e2e_latency.png")


# ── Figure 6: Doris write throughput ─────────────────────────────────────────

def _load_batches(run_id: str) -> list:
    p = RESULTS_SPARK / run_id / "batches.csv"
    if not p.exists():
        return []
    with open(p) as f:
        return list(csv.DictReader(f))


def fig_spark_e2e_throughput(prefix: str):
    rate_configs = [
        (3000,  "3k rps",  "#42A5F5"),
        (10000, "10k rps", "#FF9800"),
        (20000, "20k rps", "#F44336"),
    ]
    avg_doris_rps = []

    fig, axes = plt.subplots(1, 2, figsize=(13, 5))
    fig.suptitle("Doris Sink Write Throughput (Spark → Doris)", fontsize=13)

    # ── Left: per-batch doris_write_rps line chart ──
    ax = axes[0]
    any_data = False
    for rate, label, color in rate_configs:
        rate_k = rate // 1000
        run_id = f"{prefix}sp_e2e_{rate_k}k_t1s" \
                 if (RESULTS_SPARK / f"{prefix}sp_e2e_{rate_k}k_t1s" / "batches.csv").exists() \
                 else f"{prefix}sp_e2e_{rate_k}k"
        batches = _load_batches(run_id)
        if not batches:
            print(f"  [skip batches] {run_id}"); avg_doris_rps.append(0); continue
        ids = [int(b["batch_id"]) for b in batches]
        drps = [fv(b, "doris_write_rps") / 1000 for b in batches]  # k rows/s
        ax.plot(ids, drps, marker="o", markersize=4, label=label, color=color)
        any_data = True
        # avg for right panel
        valid = [v for v in drps if v > 0]
        avg_doris_rps.append(sum(valid) / len(valid) if valid else 0)

    if not any_data:
        print("  [fig6] no batches data"); return

    ax.set_xlabel("Batch ID")
    ax.set_ylabel("Doris write throughput (k rows/s)")
    ax.set_title("Doris Write Throughput per Batch\n(each batch = 10 s trigger window)")
    ax.legend(fontsize=9)
    ax.grid(alpha=0.3)
    ax.set_ylim(bottom=0)

    # ── Right: avg Doris write k rows/s + thesis target line ──
    ax = axes[1]
    present = [(label, avg, color) for (_, label, color), avg in zip(rate_configs, avg_doris_rps) if avg > 0]
    if present:
        xlabels, vals, cols = zip(*present)
        x = np.arange(len(xlabels))
        bars = ax.bar(x, vals, color=list(cols), width=0.5, edgecolor="white")
        ax.bar_label(bars, fmt="%.1fk", fontsize=9, padding=3)
        ax.set_xticks(x); ax.set_xticklabels(xlabels)
        ax.axhline(3, color="red", linewidth=1.5, linestyle="--")
        ax.text(len(xlabels) - 0.5, 3.3, "thesis target (3k rows/s)", color="red", fontsize=8, ha="right")
        ax.set_ylabel("Avg Doris write (k rows/s)")
        ax.set_title("Avg Doris Write Throughput per Rate\n(sink not the bottleneck if ≥ target)")
        ax.set_ylim(0, max(vals) * 1.35)

    fig.tight_layout()
    savefig(fig, "fig6_spark_e2e_throughput.png")


# ── Figure 7: Per-batch latency timeseries ───────────────────────────────────

def fig_batch_timeseries(prefix: str):
    # Prefer 1s-trigger 10k; fall back to 10s-trigger 10k then 3k
    for candidate in [f"{prefix}sp_e2e_10k_t1s", f"{prefix}sp_e2e_10k",
                      f"{prefix}sp_e2e_3k_t1s",  f"{prefix}sp_e2e_3k"]:
        p = RESULTS_SPARK / candidate / "batches.csv"
        if p.exists():
            run_id = candidate
            break
    else:
        print("  [fig7] no batches.csv found"); return
    batches = []
    with open(p) as f:
        for row in csv.DictReader(f):
            batches.append(row)

    if len(batches) < 2:
        print(f"  [fig7] too few batches"); return

    ids = [int(b["batch_id"]) for b in batches]

    def col(key):
        return [fv(b, key) for b in batches]

    fig, axes = plt.subplots(2, 2, figsize=(13, 8))
    fig.suptitle(f"Per-Batch Metrics — {run_id}", fontsize=13)

    ax = axes[0][0]
    ax.plot(ids, [v/1000 for v in col("input_rps")],  marker="o", color=THESIS_PALETTE["input"],  label="Input")
    ax.plot(ids, [v/1000 for v in col("processed_rps")], marker="s", color=THESIS_PALETTE["proc"], label="Processed")
    ax.set_xlabel("Batch ID"); ax.set_ylabel("k rows/s"); ax.set_title("Throughput per Batch")
    ax.legend(); ax.grid(alpha=0.3)

    ax = axes[0][1]
    ax.plot(ids, col("batch_duration_ms"), marker="o", color=THESIS_PALETTE["kafka"], label="Batch duration")
    ax.plot(ids, col("add_batch_ms"),      marker="s", color=THESIS_PALETTE["spark"], label="add_batch")
    ax.set_xlabel("Batch ID"); ax.set_ylabel("ms"); ax.set_title("Batch Duration (ms)")
    ax.legend(); ax.grid(alpha=0.3)

    ax = axes[1][0]
    sp99 = col("spark_lat_p99_ms")
    e99  = col("e2e_lat_p99_ms")
    if any(v > 0 for v in e99):
        ax.plot(ids, [v/1000 for v in sp99], marker="o", color=THESIS_PALETTE["kafka"], label="Kafka→Spark p99")
        ax.plot(ids, [v/1000 for v in e99],  marker="s", color=THESIS_PALETTE["e2e"],   label="E2E p99")
        ax.set_ylabel("Latency (s)")
    else:
        ax.plot(ids, [v/1000 for v in sp99], marker="o", color=THESIS_PALETTE["kafka"], label="Kafka→Spark p99")
        ax.set_ylabel("Latency (s)")
    ax.set_xlabel("Batch ID"); ax.set_title("End-to-End Latency per Batch")
    ax.legend(); ax.grid(alpha=0.3)

    ax = axes[1][1]
    dms = col("doris_write_ms")
    lag = col("consumer_lag")
    if any(v > 0 for v in dms):
        ax.plot(ids, dms, marker="o", color=THESIS_PALETTE["doris"], label="Doris write ms")
        ax2 = ax.twinx()
        ax2.plot(ids, lag, marker="^", color="gray", linestyle="--", label="Consumer lag")
        ax2.set_ylabel("Consumer lag (rows)"); ax2.legend(loc="upper right")
    else:
        ax.plot(ids, lag, marker="^", color="gray", label="Consumer lag")
    ax.set_xlabel("Batch ID"); ax.set_ylabel("ms"); ax.set_title("Doris Write Time & Consumer Lag")
    ax.legend(loc="upper left"); ax.grid(alpha=0.3)

    fig.tight_layout()
    savefig(fig, "fig7_batch_timeseries.png")


# ── Figure 8: Summary comparison (no-sink vs e2e) ────────────────────────────

def fig_nosink_vs_e2e(prefix: str):
    rates = [3000, 10000, 20000]
    labels = ["3k rps", "10k rps", "20k rps"]

    nosink_proc, e2e_proc = [], []
    nosink_dur,  e2e_dur  = [], []

    for rate in rates:
        for kind, proc_list, dur_list in [
            ("nosink", nosink_proc, nosink_dur),
            ("e2e",    e2e_proc,    e2e_dur),
        ]:
            rate_k = rate // 1000
            run_id_t1s = f"{prefix}sp_{kind}_{rate_k}k_t1s"
            run_id = run_id_t1s if (RESULTS_SPARK / run_id_t1s / "summary.csv").exists() \
                     else f"{prefix}sp_{kind}_{rate_k}k"
            p = RESULTS_SPARK / run_id / "summary.csv"
            if not p.exists():
                proc_list.append(0); dur_list.append(0); continue
            d = read_csv(p)
            proc_list.append(fv(d, "avg_processed_rps") / 1000)
            dur_list.append(fv(d, "batch_dur_p50_ms"))

    if all(v == 0 for v in nosink_proc + e2e_proc):
        print("  [fig8] no data"); return

    fig, axes = plt.subplots(1, 2, figsize=(12, 4))
    fig.suptitle("No-Sink vs E2E (with Doris) — Impact of Sink on Spark Performance", fontsize=13)

    x = np.arange(len(labels))
    w = 0.35

    ax = axes[0]
    b1 = ax.bar(x - w/2, nosink_proc, w, label="No-sink",    color=THESIS_PALETTE["kafka"],  edgecolor="white")
    b2 = ax.bar(x + w/2, e2e_proc,    w, label="With Doris", color=THESIS_PALETTE["doris"],  edgecolor="white")
    ax.bar_label(b1, fmt="%.1fk", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.1fk", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("Processed k rows/s"); ax.set_title("Processed Throughput")
    ax.legend()
    ax.set_ylim(0, max(nosink_proc + e2e_proc + [0.01]) * 1.3)

    ax = axes[1]
    b1 = ax.bar(x - w/2, nosink_dur, w, label="No-sink",    color=THESIS_PALETTE["kafka"],  edgecolor="white")
    b2 = ax.bar(x + w/2, e2e_dur,    w, label="With Doris", color=THESIS_PALETTE["doris"],  edgecolor="white")
    ax.bar_label(b1, fmt="%.0fms", fontsize=8, padding=2)
    ax.bar_label(b2, fmt="%.0fms", fontsize=8, padding=2)
    ax.set_xticks(x); ax.set_xticklabels(labels)
    ax.set_ylabel("Batch duration p50 (ms)"); ax.set_title("Batch Duration p50")
    ax.legend()
    ax.set_ylim(0, max(nosink_dur + e2e_dur + [1]) * 1.3)

    fig.tight_layout()
    savefig(fig, "fig8_nosink_vs_e2e.png")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--prefix", default="thesis_",
                    help="Run ID prefix (default: thesis_)")
    args = ap.parse_args()
    prefix = args.prefix

    print(f"Generating figures for prefix='{prefix}' → {FIGURES_DIR}")

    fig_kafka_perf_throughput(prefix)
    fig_kafka_perf_latency(prefix)
    fig_kafka_realistic(prefix)
    fig_spark_nosink_throughput(prefix)
    fig_spark_e2e_latency(prefix)
    fig_spark_e2e_throughput(prefix)
    fig_batch_timeseries(prefix)
    fig_nosink_vs_e2e(prefix)

    print(f"\nAll figures saved to {FIGURES_DIR}")


if __name__ == "__main__":
    main()
