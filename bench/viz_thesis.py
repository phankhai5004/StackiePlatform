"""
Generate thesis evaluation figures from ufms.bench_results.

Outputs PDF figures into thesis_report/graphics/Evaluation/:
  - eval_eps_sweep.pdf          (S1: P@K + ARE vs epsilon, Spark+Python SS)
  - eval_algo_compare.pdf       (S2: grouped bars per algo per engine)
  - eval_engine_compare.pdf     (S3: side-by-side Spark vs Python at SS baseline)
  - eval_pk_vs_are_scatter.pdf  (Pareto: P@K vs ARE per (engine, algo) point)
  - eval_capacity_vs_pk.pdf     (Spark SS: capacity = K/ε on x-axis vs P@K)

Also dumps the underlying numeric tables to CSV for traceability.

Run: uv run python bench/viz_thesis.py
"""
import os
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pymysql

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "Evaluation"
CSV_DIR = ROOT / "results" / "thesis_tables"
FIG_DIR.mkdir(parents=True, exist_ok=True)
CSV_DIR.mkdir(parents=True, exist_ok=True)

ENGINE_COLORS = {"spark": "#E25822", "python": "#1f77b4", "flink": "#2ca02c"}
ALGO_COLORS = {
    "exact": "#2196F3",
    "ss":    "#4CAF50",
    "mg":    "#FF9800",
    "cms":   "#9C27B0",
    "lc":    "#F44336",
}
ALGO_LABEL = {
    "exact": "Exact",
    "ss":    "Space-Saving",
    "mg":    "Misra-Gries",
    "cms":   "Count-Min",
    "lc":    "Lossy Counting",
}

plt.rcParams.update({
    "font.size":        10,
    "axes.titlesize":   11,
    "axes.labelsize":   10,
    "legend.fontsize":  9,
    "xtick.labelsize":  9,
    "ytick.labelsize":  9,
    "figure.dpi":       120,
    "savefig.dpi":      150,
    "savefig.bbox":     "tight",
    "pdf.fonttype":     42,
})


def fetch_df(run_prefix: str = ""):
    """Pull bench_results rows with valid precision_at_k.

    run_prefix (e.g. "ord_") restricts to run_id LIKE '<prefix>%', so the thesis
    accuracy figures can use only the clean ordered re-bench rows and ignore the
    old non-deterministic parallel-mode rows. Empty = current behaviour (all rows).
    """
    conn = pymysql.connect(
        host="stackie1", port=9030, user="root",
        password="Stackie@DATN253", database="ufms",
    )
    prefix_clause = "AND run_id LIKE %(p)s" if run_prefix else ""
    # Cap each (engine, algo, epsilon) cell to first-10 reps by ts_start ASC.
    # Gives equal n across cells (Option B for statistical fairness).
    # Also excludes S6 watermark-sweep rows (non-default Delta W) so algo/eps
    # charts only see watermark=30 baseline runs.
    sql = """
        WITH ranked AS (
            SELECT run_id, engine, algo, epsilon, k, slice,
                   precision_at_k, recall_at_k, are, kendall_tau,
                   e2e_p50_ms, e2e_p95_ms, e2e_p99_ms,
                   state_mb, ts_start, notes,
                   ROW_NUMBER() OVER (
                       PARTITION BY engine, algo, epsilon
                       ORDER BY ts_start ASC
                   ) AS rn
            FROM bench_results
            WHERE precision_at_k IS NOT NULL
              {prefix_clause}
              AND (notes IS NULL
                   OR notes NOT LIKE '%%watermark_s=0%%'
                   AND notes NOT LIKE '%%watermark_s=15%%'
                   AND notes NOT LIKE '%%watermark_s=60%%'
                   AND notes NOT LIKE '%%watermark_s=120%%')
        )
        SELECT run_id, engine, algo, epsilon, k, slice,
               precision_at_k, recall_at_k, are, kendall_tau,
               e2e_p50_ms, e2e_p95_ms, e2e_p99_ms,
               state_mb, ts_start
        FROM ranked
        WHERE rn <= 10
    """.format(prefix_clause=prefix_clause)
    # Always pass a params dict (even empty) so pymysql runs %-substitution and
    # the doubled %% in the LIKE patterns unescape to single % in both cases.
    df = pd.read_sql(sql, conn, params={"p": f"{run_prefix}%"} if run_prefix else {})
    conn.close()
    return df


def agg(df, by):
    """Group + return mean / std / n."""
    g = df.groupby(by).agg(
        n=("precision_at_k", "count"),
        pk_mean=("precision_at_k", "mean"),
        pk_std=("precision_at_k", "std"),
        are_mean=("are", "mean"),
        are_std=("are", "std"),
    ).reset_index()
    g["pk_std"] = g["pk_std"].fillna(0.0)
    g["are_std"] = g["are_std"].fillna(0.0)
    return g


# ─── Fig 1 — S1 ε sweep (Spark SS + Python SS) ───────────────────────────────

def fig_eps_sweep(df):
    sub = df[df["algo"] == "ss"]
    g = agg(sub, ["engine", "epsilon"]).sort_values(["engine", "epsilon"])
    g.to_csv(CSV_DIR / "eval_eps_sweep.csv", index=False)

    fig, axes = plt.subplots(1, 2, figsize=(8.5, 3.3))
    for engine in ("spark", "python", "flink"):
        sub_g = g[g["engine"] == engine]
        if sub_g.empty:
            continue
        axes[0].errorbar(
            sub_g["epsilon"], sub_g["pk_mean"], yerr=sub_g["pk_std"],
            marker="o", capsize=3, lw=1.8, label=engine.capitalize(),
            color=ENGINE_COLORS[engine],
        )
        axes[1].errorbar(
            sub_g["epsilon"], sub_g["are_mean"], yerr=sub_g["are_std"],
            marker="s", capsize=3, lw=1.8, label=engine.capitalize(),
            color=ENGINE_COLORS[engine],
        )
    for ax in axes:
        ax.set_xscale("log")
        ax.set_xlabel(r"Sketch error bound $\varepsilon$")
        ax.grid(alpha=0.3)
    axes[0].set_ylabel("Precision@10")
    axes[0].set_ylim(0, 1.05)
    axes[0].set_title("(a) Accuracy vs $\\varepsilon$")
    axes[1].set_ylabel("Average Relative Error")
    axes[1].set_ylim(0, 1.05)
    axes[1].set_title("(b) Error vs $\\varepsilon$")
    axes[0].legend(loc="lower right")
    axes[1].legend(loc="upper right")
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_eps_sweep.pdf")
    plt.savefig(FIG_DIR / "eval_eps_sweep.png", dpi=110)
    plt.close()
    print("Saved eval_eps_sweep.pdf")


# ─── Fig 2 — S2 algo comparison (grouped bars) ───────────────────────────────

def fig_algo_compare(df):
    sub = df[df["epsilon"] == 0.01]
    g = agg(sub, ["engine", "algo"])
    g["algo_label"] = g["algo"].map(ALGO_LABEL)
    g.to_csv(CSV_DIR / "eval_algo_compare.csv", index=False)

    algos = ["exact", "ss", "mg", "cms", "lc"]
    engines = ["spark", "python", "flink"]
    width = 0.25
    x = np.arange(len(algos))

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.5))
    for i, engine in enumerate(engines):
        offsets = x + (i - 1) * width
        rows = [g[(g.engine == engine) & (g.algo == a)] for a in algos]
        pk_m  = [r["pk_mean"].iloc[0]  if len(r) else np.nan for r in rows]
        pk_s  = [r["pk_std"].iloc[0]   if len(r) else 0.0    for r in rows]
        are_m = [r["are_mean"].iloc[0] if len(r) else np.nan for r in rows]
        are_s = [r["are_std"].iloc[0]  if len(r) else 0.0    for r in rows]
        axes[0].bar(offsets, pk_m, width, yerr=pk_s, capsize=3,
                    label=engine.capitalize(), color=ENGINE_COLORS[engine])
        axes[1].bar(offsets, are_m, width, yerr=are_s, capsize=3,
                    label=engine.capitalize(), color=ENGINE_COLORS[engine])

    for ax, ylab, title in (
        (axes[0], "Precision@10", "(a) Accuracy by algorithm"),
        (axes[1], "Average Relative Error", "(b) Error by algorithm"),
    ):
        ax.set_xticks(x)
        ax.set_xticklabels([ALGO_LABEL[a] for a in algos], rotation=20, ha="right")
        ax.set_ylabel(ylab)
        ax.set_title(title)
        ax.set_ylim(0, 1.05)
        ax.grid(axis="y", alpha=0.3)
        ax.legend(loc="upper right")
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_algo_compare.pdf")
    plt.savefig(FIG_DIR / "eval_algo_compare.png", dpi=110)
    plt.close()
    print("Saved eval_algo_compare.pdf")


# ─── Fig 3 — S3 engine comparison (Spark vs Python SS baseline) ──────────────

def fig_engine_compare(df):
    sub = df[(df["algo"] == "ss") & (df["epsilon"] == 0.01)]
    g = agg(sub, ["engine"]).sort_values("engine")
    g.to_csv(CSV_DIR / "eval_engine_compare.csv", index=False)

    fig, ax = plt.subplots(figsize=(5.5, 3.5))
    engines = g["engine"].tolist()
    x = np.arange(len(engines))
    width = 0.35
    bars_pk = ax.bar(x - width/2, g["pk_mean"], width, yerr=g["pk_std"],
                     capsize=4, label="Precision@10", color="#4CAF50")
    bars_are = ax.bar(x + width/2, g["are_mean"], width, yerr=g["are_std"],
                      capsize=4, label="ARE", color="#F44336")

    for bar, v in zip(bars_pk, g["pk_mean"]):
        ax.text(bar.get_x() + bar.get_width()/2, v + 0.02, f"{v:.2f}",
                ha="center", va="bottom", fontsize=9)
    for bar, v in zip(bars_are, g["are_mean"]):
        ax.text(bar.get_x() + bar.get_width()/2, v + 0.02, f"{v:.2f}",
                ha="center", va="bottom", fontsize=9)

    ax.set_xticks(x)
    ax.set_xticklabels([e.capitalize() for e in engines])
    ax.set_ylabel("Score")
    ax.set_title("Engine comparison (SS, $\\varepsilon{=}0.01$, $K{=}10$)")
    ax.set_ylim(0, 1.05)
    ax.grid(axis="y", alpha=0.3)
    ax.legend(loc="upper right")
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_engine_compare.pdf")
    plt.savefig(FIG_DIR / "eval_engine_compare.png", dpi=110)
    plt.close()
    print("Saved eval_engine_compare.pdf")


# ─── Fig 4 — P@K vs ARE scatter (Pareto) ─────────────────────────────────────

def fig_pareto(df):
    sub = df[df["epsilon"] == 0.01]
    g = agg(sub, ["engine", "algo"])
    g.to_csv(CSV_DIR / "eval_pareto.csv", index=False)

    fig, ax = plt.subplots(figsize=(6.5, 4.0))
    ENG_MARKER = {"spark": "o", "python": "s", "flink": "^"}
    for engine in ("spark", "python", "flink"):
        for algo in ("exact", "ss", "mg", "cms", "lc"):
            row = g[(g.engine == engine) & (g.algo == algo)]
            if not len(row):
                continue
            marker = ENG_MARKER.get(engine, "o")
            ax.errorbar(
                row["are_mean"], row["pk_mean"],
                xerr=row["are_std"], yerr=row["pk_std"],
                marker=marker, ms=10, mfc=ALGO_COLORS[algo],
                mec=ENGINE_COLORS[engine], mew=2.0,
                ecolor=ALGO_COLORS[algo], elinewidth=1.0, capsize=3, ls="",
            )
            ax.annotate(
                f"{engine[0].upper()}-{ALGO_LABEL[algo]}",
                (row["are_mean"].iloc[0], row["pk_mean"].iloc[0]),
                textcoords="offset points", xytext=(7, 4), fontsize=8,
            )

    ax.set_xlabel("Average Relative Error (lower = better)")
    ax.set_ylabel("Precision@10 (higher = better)")
    ax.set_title("Accuracy / error trade-off at $\\varepsilon{=}0.01$, $K{=}10$")
    ax.set_xlim(0, 1.05)
    ax.set_ylim(0, 1.05)
    ax.grid(alpha=0.3)

    legend_engines = [
        plt.Line2D([0], [0], marker="o", color="w", mfc="gray",
                   mec="black", ms=10, label="Spark"),
        plt.Line2D([0], [0], marker="s", color="w", mfc="gray",
                   mec="black", ms=10, label="Python"),
        plt.Line2D([0], [0], marker="^", color="w", mfc="gray",
                   mec="black", ms=10, label="Flink"),
    ]
    legend_algos = [
        plt.Line2D([0], [0], marker="o", color="w",
                   mfc=ALGO_COLORS[a], mec="black", ms=10,
                   label=ALGO_LABEL[a]) for a in ("exact","ss","mg","cms","lc")
    ]
    leg1 = ax.legend(handles=legend_engines, loc="lower left", title="Engine")
    ax.add_artist(leg1)
    ax.legend(handles=legend_algos, loc="lower right", title="Algorithm",
              fontsize=8)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_pk_vs_are_scatter.pdf")
    plt.savefig(FIG_DIR / "eval_pk_vs_are_scatter.png", dpi=110)
    plt.close()
    print("Saved eval_pk_vs_are_scatter.pdf")


# ─── Fig 5 — Capacity sweep (K/ε vs P@K), Spark SS only ──────────────────────

def fig_capacity(df):
    sub = df[(df["engine"] == "spark") & (df["algo"] == "ss")].copy()
    sub["capacity"] = (sub["k"] / sub["epsilon"]).astype(int)
    g = agg(sub, ["capacity", "epsilon"]).sort_values("capacity")
    g.to_csv(CSV_DIR / "eval_capacity.csv", index=False)

    fig, ax = plt.subplots(figsize=(6.5, 3.5))
    ax.errorbar(g["capacity"], g["pk_mean"], yerr=g["pk_std"],
                marker="o", capsize=4, lw=2.0, color=ENGINE_COLORS["spark"],
                label="Precision@10")
    ax2 = ax.twinx()
    ax2.errorbar(g["capacity"], g["are_mean"], yerr=g["are_std"],
                 marker="s", capsize=4, lw=2.0, ls="--", color="#F44336",
                 label="ARE")
    ax.set_xscale("log")
    ax.set_xlabel(r"Sketch capacity $k' = K/\varepsilon$ (number of counters)")
    ax.set_ylabel("Precision@10", color=ENGINE_COLORS["spark"])
    ax2.set_ylabel("Average Relative Error", color="#F44336")
    ax.set_ylim(0, 1.05)
    ax2.set_ylim(0, 1.05)
    ax.set_title("Spark Space-Saving: sketch capacity vs accuracy / error")
    ax.grid(alpha=0.3)
    for eps, cap in zip(g["epsilon"], g["capacity"]):
        ax.annotate(f"$\\varepsilon{{=}}{eps:g}$",
                    (cap, 0.02), ha="center", fontsize=7)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_capacity_vs_pk.pdf")
    plt.savefig(FIG_DIR / "eval_capacity_vs_pk.png", dpi=110)
    plt.close()
    print("Saved eval_capacity_vs_pk.pdf")


def main():
    import argparse
    ap = argparse.ArgumentParser(description="Thesis accuracy figures from bench_results")
    ap.add_argument("--run-prefix", default="",
                    help="restrict to run_id LIKE '<prefix>%' (e.g. ord_ for the "
                         "ordered re-bench rows); empty = all rows (legacy behaviour)")
    args = ap.parse_args()
    df = fetch_df(args.run_prefix)
    if args.run_prefix:
        print(f"[viz_thesis] filtered to run_id prefix '{args.run_prefix}'")
    print(f"Loaded {len(df)} valid rows from bench_results")
    print(f"Engines: {sorted(df.engine.unique())}")
    print(f"Algos: {sorted(df.algo.unique())}")
    print(f"Eps values: {sorted(df.epsilon.unique())}")
    fig_eps_sweep(df)
    fig_algo_compare(df)
    fig_engine_compare(df)
    fig_pareto(df)
    fig_capacity(df)
    print(f"\nAll figures saved to {FIG_DIR}")
    print(f"Underlying CSVs saved to {CSV_DIR}")


if __name__ == "__main__":
    main()
