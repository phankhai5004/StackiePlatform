"""
Reads benchmark results from Doris bench_results + topk_cells and
generates the four thesis figures:

  figures/i6_accuracy_vs_memory.png   — ε sweep
  figures/i6_throughput_pareto.png    — rec/s × p95-latency
  figures/i6_engine_compare.png       — bar chart at baseline config
  figures/i6_saturation.png           — rate vs lag curve per engine

Usage:
    uv run python bench/aggregate.py --run-prefix bench_

Requires: matplotlib, pandas, pymysql
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker
import pandas as pd
import pymysql

from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

FIGURES_DIR = Path(__file__).parent.parent / "figures"
FIGURES_DIR.mkdir(exist_ok=True)


def fetch(query: str, **kwargs) -> pd.DataFrame:
    conn = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="ufms",
        cursorclass=pymysql.cursors.DictCursor,
    )
    df = pd.read_sql(query, conn, params=kwargs or None)
    conn.close()
    # Doris/pyarrow can hand back numeric columns as strings; coerce everything
    # except the known label columns so arithmetic (k/epsilon, thr/1000) works.
    for c in df.columns:
        if c not in ("engine", "algo", "run_id", "slice"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    return df


def plot_accuracy_vs_memory(run_prefix: str) -> None:
    """Figure 1: ε sweep — precision@K and ARE vs sketch memory (entries)."""
    df = fetch(
        "SELECT engine, algo, epsilon, k, precision_at_k, are, run_id "
        "FROM bench_results "
        "WHERE run_id LIKE %(p)s ORDER BY epsilon",
        p=f"{run_prefix}%",
    )
    if df.empty:
        print("[aggregate] no data for accuracy_vs_memory")
        return

    df = df.dropna(subset=["k", "epsilon"])
    df = df[df["epsilon"] > 0]
    if df.empty:
        print("[aggregate] no data for accuracy_vs_memory")
        return
    df["entries"] = (df["k"] / df["epsilon"]).round().astype(int)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(12, 5))

    for (algo, eng), grp in df.groupby(["algo", "engine"]):
        label = f"{eng}/{algo}"
        ax1.plot(grp["entries"], grp["precision_at_k"], marker="o", label=label)
        ax2.plot(grp["entries"], grp["are"], marker="o", label=label)

    ax1.set_xlabel("Sketch capacity (K/ε entries)")
    ax1.set_ylabel("Precision@K")
    ax1.set_xscale("log")
    ax1.set_title("Precision@K vs Sketch Memory")
    ax1.legend(fontsize=8)
    ax1.grid(True, alpha=0.3)

    ax2.set_xlabel("Sketch capacity (K/ε entries)")
    ax2.set_ylabel("Average Relative Error")
    ax2.set_xscale("log")
    ax2.set_yscale("log")
    ax2.set_title("ARE vs Sketch Memory")
    ax2.legend(fontsize=8)
    ax2.grid(True, alpha=0.3)

    fig.tight_layout()
    out = FIGURES_DIR / "i6_accuracy_vs_memory.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[aggregate] saved {out}")


def plot_throughput_pareto(run_prefix: str) -> None:
    """Figure 2: Pareto — throughput vs p95 latency, one point per (engine, algo, rate)."""
    df = fetch(
        "SELECT engine, algo, rate_rps, processing_rate AS throughput_rps, "
        "e2e_p95_ms AS p95_latency_ms, run_id "
        "FROM bench_results "
        "WHERE run_id LIKE %(p)s",
        p=f"{run_prefix}%",
    )
    if df.empty:
        print("[aggregate] no data for throughput_pareto")
        return

    fig, ax = plt.subplots(figsize=(9, 6))
    markers = {"spark": "o", "flink": "s", "python": "^"}
    colors_algos = {"ss": "#1f77b4", "mg": "#ff7f0e", "cms": "#2ca02c",
                    "lc": "#d62728", "exact": "#9467bd"}

    for (eng, algo), grp in df.groupby(["engine", "algo"]):
        ax.scatter(
            grp["throughput_rps"] / 1000,
            grp["p95_latency_ms"],
            marker=markers.get(eng, "o"),
            color=colors_algos.get(algo, "black"),
            s=80, alpha=0.8,
            label=f"{eng}/{algo}",
        )

    ax.axhline(2000, linestyle="--", color="red", alpha=0.5, label="2s SLA")
    ax.set_xlabel("Throughput (K rec/s)")
    ax.set_ylabel("p95 Latency (ms)")
    ax.set_title("Throughput–Latency Pareto")
    ax.legend(fontsize=8, ncol=2)
    ax.grid(True, alpha=0.3)
    ax.set_yscale("log")

    fig.tight_layout()
    out = FIGURES_DIR / "i6_throughput_pareto.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[aggregate] saved {out}")


def plot_engine_compare(run_prefix: str) -> None:
    """Figure 3: Bar chart — accuracy, latency, memory at baseline config."""
    df = fetch(
        "SELECT engine, algo, precision_at_k, are, e2e_p95_ms AS p95_latency_ms, "
        "rss_mb_avg AS mem_mb "
        "FROM bench_results "
        "WHERE run_id LIKE %(p)s AND epsilon=0.01 AND k=10 AND rate_rps=100000",
        p=f"{run_prefix}%",
    )
    if df.empty:
        print("[aggregate] no data for engine_compare")
        return

    df["label"] = df["engine"] + "/" + df["algo"]
    metrics = [
        ("precision_at_k", "Precision@10", False),
        ("p95_latency_ms", "p95 Latency (ms)", True),
        ("mem_mb",         "Memory (MB)",     True),
    ]

    fig, axes = plt.subplots(1, 3, figsize=(15, 5))
    for ax, (col, title, log_scale) in zip(axes, metrics):
        df_sorted = df.sort_values(col, ascending=False)
        bars = ax.bar(df_sorted["label"], df_sorted[col])
        ax.set_title(title)
        ax.set_xticklabels(df_sorted["label"], rotation=30, ha="right", fontsize=8)
        if log_scale:
            ax.set_yscale("log")
        ax.grid(True, axis="y", alpha=0.3)

    fig.suptitle("Engine × Algorithm Comparison (ε=0.01, K=10, 100K rps)")
    fig.tight_layout()
    out = FIGURES_DIR / "i6_engine_compare.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[aggregate] saved {out}")


def plot_saturation(run_prefix: str) -> None:
    """Figure 4: rate vs consumer lag — mark saturation point per engine."""
    df = fetch(
        "SELECT engine, algo, rate_rps, processing_rate AS throughput_rps "
        "FROM bench_results "
        "WHERE run_id LIKE %(p)s ORDER BY engine, algo, rate_rps",
        p=f"{run_prefix}%",
    )
    if df.empty:
        print("[aggregate] no data for saturation")
        return

    fig, ax = plt.subplots(figsize=(9, 6))
    for (eng, algo), grp in df.groupby(["engine", "algo"]):
        ax.plot(grp["rate_rps"] / 1000, grp["throughput_rps"] / 1000,
                marker="o", label=f"{eng}/{algo}")

    # Ideal line (saturation = input rate)
    max_rate = df["rate_rps"].max() / 1000
    ax.plot([0, max_rate], [0, max_rate], "k--", alpha=0.4, label="ideal (no lag)")

    ax.set_xlabel("Producer rate (K rec/s)")
    ax.set_ylabel("Sustained throughput (K rec/s)")
    ax.set_title("Saturation Curve — where throughput < input rate, lag grows")
    ax.legend(fontsize=8)
    ax.grid(True, alpha=0.3)

    fig.tight_layout()
    out = FIGURES_DIR / "i6_saturation.png"
    fig.savefig(out, dpi=150)
    plt.close(fig)
    print(f"[aggregate] saved {out}")


def main():
    ap = argparse.ArgumentParser(description="Aggregate benchmark results → figures")
    ap.add_argument("--run-prefix", default="bench_",
                    help="Filter bench_results by run_id LIKE <prefix>%")
    args = ap.parse_args()

    for fn in (plot_accuracy_vs_memory, plot_throughput_pareto,
               plot_engine_compare, plot_saturation):
        try:
            fn(args.run_prefix)
        except Exception as e:
            print(f"[aggregate] {fn.__name__} skipped: {e}")
    print(f"[aggregate] figures written to {FIGURES_DIR}/")


if __name__ == "__main__":
    main()
