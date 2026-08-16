#!/usr/bin/env python3
"""
Fig-cost-1: Bar chart — $/1M events per engine, 3 pricing profiles overlaid.
Fig-cost-2: Stacked bar — cost breakdown (compute_cpu / compute_mem / egress) per engine.
Output: figures/COST/fig_cost_1_per_event.pdf
        figures/COST/fig_cost_2_breakdown.pdf
"""

import sys
from pathlib import Path

import pymysql
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patches as mpatches

DORIS_FE, DORIS_PORT = "stackie1", 9030
DORIS_USER, DORIS_PASS = "root", "Stackie@DATN253"
OUT = str(Path(__file__).resolve().parents[1] / "figures" / "COST")
Path(OUT).mkdir(parents=True, exist_ok=True)

PROFILES  = ["aws_ondemand", "aws_spot", "gcp_ondemand"]
P_LABELS  = {"aws_ondemand": "AWS On-Demand", "aws_spot": "AWS Spot", "gcp_ondemand": "GCP On-Demand"}
P_COLORS  = {"aws_ondemand": "#2196F3", "aws_spot": "#FF9800", "gcp_ondemand": "#4CAF50"}
ENG_ORDER = ["python", "flink", "spark"]
ENG_LABELS= {"python": "Python", "flink": "Flink",
             "spark": "Spark+Iceberg"}

# Pricing rates for breakdown decomposition
CPU_RATES = {"aws_ondemand": 0.0630, "aws_spot": 0.02119, "gcp_ondemand": 0.06551}
MEM_RATES = {"aws_ondemand": 0.00788, "aws_spot": 0.00265, "gcp_ondemand": 0.00819}


def query(sql):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms", charset="utf8mb4",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def fetch_data():
    # Driven directly from cost_results (the measured cost-instrumentation pass).
    # The earlier JOIN to bench_results was dropped because the accuracy re-run
    # replaced bench_results run_ids, orphaning the cost rows; cost_results holds
    # the same per-run measured figures keyed by engine. Restricted to the three
    # streaming engines (Dask removed from the study).
    rows = query("""
        SELECT cr.engine, cr.pricing_profile,
               cr.vcpu_hr, cr.memory_gb_hr, cr.cost_compute_usd,
               cr.cost_total_usd, cr.cost_per_1m_usd
        FROM cost_results cr
        WHERE cr.source_table = 'bench_results'
          AND cr.engine IN ('python','flink','spark')
          AND cr.cost_per_1m_usd IS NOT NULL
          AND cr.notes LIKE 'MEASURED%'
    """)
    return pd.DataFrame(rows)


def fig_cost_1(df):
    """Bar chart: $/1M events per engine × profile (mean ± std, n=10 reps)."""
    grouped = (df.groupby(["engine", "pricing_profile"])["cost_per_1m_usd"]
                 .agg(["mean", "std"])
                 .reset_index())

    fig, ax = plt.subplots(figsize=(8, 5))
    x = np.arange(len(ENG_ORDER))
    n_prof = len(PROFILES)
    w = 0.22
    offset = np.linspace(-(n_prof-1)*w/2, (n_prof-1)*w/2, n_prof)

    for i, prof in enumerate(PROFILES):
        sub = grouped[grouped["pricing_profile"] == prof].set_index("engine")
        means = [sub.loc[e, "mean"] if e in sub.index else 0 for e in ENG_ORDER]
        stds  = [sub.loc[e, "std"]  if e in sub.index else 0 for e in ENG_ORDER]
        ax.bar(x + offset[i], means, w, yerr=stds, capsize=3,
               color=P_COLORS[prof], label=P_LABELS[prof], alpha=0.88)

    ax.set_xticks(x)
    ax.set_xticklabels([ENG_LABELS[e] for e in ENG_ORDER], fontsize=11)
    ax.set_ylabel("Cost per 1M Events (USD)", fontsize=11)
    ax.set_title("Fig-cost-1: Operational Cost per 1M Events by Engine", fontsize=12)
    ax.legend(fontsize=9)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"${v:.4f}"))
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    out = f"{OUT}/fig_cost_1_per_event.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")


def fig_cost_2(df):
    """
    Stacked bar: cost decomposition per engine (cpu_compute / mem_compute / egress).
    Uses mean cost_total × fraction derived from vcpu_hr × cpu_rate vs mem_gb_hr × mem_rate.
    Egress = 0 for bench_results (not measured).
    """
    # Compute per-row split
    rows_split = []
    for _, r in df.iterrows():
        prof = r["pricing_profile"]
        vcpu_hr  = float(r["vcpu_hr"])
        mem_hr   = float(r["memory_gb_hr"])
        cpu_cost = vcpu_hr  * CPU_RATES[prof]
        mem_cost = mem_hr   * MEM_RATES[prof]
        tot      = float(r["cost_total_usd"])
        records  = tot / float(r["cost_per_1m_usd"]) * 1e6 if float(r["cost_per_1m_usd"]) > 0 else 36e6
        rows_split.append({
            "engine": r["engine"], "pricing_profile": prof,
            "cpu_per_1m":  cpu_cost  / (records / 1e6),
            "mem_per_1m":  mem_cost  / (records / 1e6),
            "egress_per_1m": 0.0,
        })
    split_df = pd.DataFrame(rows_split)
    grouped  = split_df.groupby(["engine", "pricing_profile"])[
        ["cpu_per_1m", "mem_per_1m", "egress_per_1m"]].mean().reset_index()

    fig, axes = plt.subplots(1, len(PROFILES), figsize=(12, 5), sharey=True)
    colors = {"cpu_per_1m": "#1565C0", "mem_per_1m": "#42A5F5", "egress_per_1m": "#FFA726"}
    comp_labels = {"cpu_per_1m": "CPU", "mem_per_1m": "Memory", "egress_per_1m": "Egress"}

    for ax, prof in zip(axes, PROFILES):
        sub = grouped[grouped["pricing_profile"] == prof].set_index("engine")
        xs  = np.arange(len(ENG_ORDER))
        bottoms = np.zeros(len(ENG_ORDER))
        for comp in ["cpu_per_1m", "mem_per_1m", "egress_per_1m"]:
            vals = [sub.loc[e, comp] if e in sub.index else 0 for e in ENG_ORDER]
            ax.bar(xs, vals, 0.55, bottom=bottoms, color=colors[comp],
                   label=comp_labels[comp], alpha=0.9)
            bottoms += np.array(vals)
        ax.set_xticks(xs)
        ax.set_xticklabels([ENG_LABELS[e] for e in ENG_ORDER], fontsize=9)
        ax.set_title(P_LABELS[prof], fontsize=10)
        ax.grid(axis="y", alpha=0.3)
        if ax == axes[0]:
            ax.set_ylabel("Cost per 1M Events (USD)", fontsize=10)
            ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"${v:.4f}"))

    patches = [mpatches.Patch(color=colors[c], label=comp_labels[c])
               for c in ["cpu_per_1m", "mem_per_1m", "egress_per_1m"]]
    fig.legend(handles=patches, loc="upper right", fontsize=9)
    fig.suptitle("Fig-cost-2: Cost Breakdown by Component per Engine", fontsize=12)
    plt.tight_layout()
    out = f"{OUT}/fig_cost_2_breakdown.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")


def main():
    df = fetch_data()
    print(f"Loaded {len(df)} rows (medium slice, bench_results)")
    # Convert numeric cols
    for c in ["vcpu_hr", "memory_gb_hr", "cost_compute_usd", "cost_total_usd", "cost_per_1m_usd"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    fig_cost_1(df)
    fig_cost_2(df)
    print("Done.")


if __name__ == "__main__":
    main()
