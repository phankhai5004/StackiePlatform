#!/usr/bin/env python3
"""
Fig-cost-5: Line chart — projected $/day at 1×, 10×, 100× ingest rate.
Base rate from bench (rate_rps=100,000 events/sec per run).
All 3 pricing profiles shown.
Output: figures/COST/fig_cost_5_projection.pdf
"""

from pathlib import Path

import pymysql
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

DORIS_FE, DORIS_PORT = "stackie1", 9030
DORIS_USER, DORIS_PASS = "root", "Stackie@DATN253"
OUT = str(Path(__file__).resolve().parents[1] / "figures" / "COST")
Path(OUT).mkdir(parents=True, exist_ok=True)

BASE_RATE_RPS = 100_000
SCALES = [1, 10, 100]
PROFILES = ["aws_ondemand", "aws_spot", "gcp_ondemand"]
P_LABELS = {"aws_ondemand": "AWS On-Demand", "aws_spot": "AWS Spot", "gcp_ondemand": "GCP On-Demand"}
P_STYLES = {"aws_ondemand": ("-", "#2196F3"), "aws_spot": ("--", "#FF9800"), "gcp_ondemand": ("-.", "#4CAF50")}
ENG_ORDER  = ["python", "flink", "spark"]
ENG_LABELS = {"python": "Python", "flink": "Flink", "spark": "Spark"}
ENG_COLORS_BASE = {"python": "#4CAF50", "flink": "#2196F3", "spark": "#F44336"}


def query(sql):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms", charset="utf8mb4",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def fetch_cost_per_1m():
    rows = query("""
        SELECT cr.engine, cr.pricing_profile,
               AVG(cr.cost_per_1m_usd) AS avg_cost_per_1m
        FROM cost_results cr
        JOIN bench_results br USING(run_id)
        WHERE cr.source_table = 'bench_results'
          AND br.slice = 'medium'
          AND cr.cost_per_1m_usd IS NOT NULL
          AND cr.notes LIKE 'MEASURED%'
          AND br.window_size_s = 300
        GROUP BY cr.engine, cr.pricing_profile
    """)
    return pd.DataFrame(rows)


def main():
    df = fetch_cost_per_1m()
    df["avg_cost_per_1m"] = pd.to_numeric(df["avg_cost_per_1m"], errors="coerce")

    # For each engine × profile: project $/day at each scale
    # cost_per_day = cost_per_1m × (rate_rps × scale × 86400 / 1e6)
    events_per_day_base = BASE_RATE_RPS * 86400  # 8.64B events/day at 1×

    fig, axes = plt.subplots(1, len(ENG_ORDER), figsize=(13, 5), sharey=False)
    x_labels = [f"{s}×\n({BASE_RATE_RPS*s/1000:.0f}k rps)" for s in SCALES]

    for ax, eng in zip(axes, ENG_ORDER):
        for prof in PROFILES:
            sub = df[(df["engine"] == eng) & (df["pricing_profile"] == prof)]
            if sub.empty:
                continue
            cost_per_1m = float(sub["avg_cost_per_1m"].iloc[0])
            ys = [cost_per_1m * (BASE_RATE_RPS * s * 86400 / 1e6) for s in SCALES]
            ls, color = P_STYLES[prof]
            ax.plot(range(len(SCALES)), ys, marker="o", linestyle=ls, color=color,
                    label=P_LABELS[prof], linewidth=2, markersize=8)

        ax.set_xticks(range(len(SCALES)))
        ax.set_xticklabels(x_labels, fontsize=9)
        ax.set_title(ENG_LABELS[eng], fontsize=11, color=ENG_COLORS_BASE[eng])
        ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"${v:,.2f}"))
        ax.set_ylabel("Projected Cost per Day (USD)" if eng == "python" else "", fontsize=9)
        ax.grid(alpha=0.3)
        if eng == "python":
            ax.legend(fontsize=8)

    fig.suptitle(
        f"Fig-cost-5: Projected Daily Cost at 1×/10×/100× Ingest Rate\n"
        f"Base: {BASE_RATE_RPS:,} events/sec  (linear extrapolation — see TtV T-COST-4)",
        fontsize=11
    )
    plt.tight_layout()
    out = f"{OUT}/fig_cost_5_projection.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")

    # Print projection table
    print("\nProjection table (aws_ondemand, $/day):")
    print(f"{'Engine':<10} {'1× rate':>12} {'10× rate':>12} {'100× rate':>12}")
    for eng in ENG_ORDER:
        sub = df[(df["engine"] == eng) & (df["pricing_profile"] == "aws_ondemand")]
        if sub.empty:
            continue
        c = float(sub["avg_cost_per_1m"].iloc[0])
        vals = [c * (BASE_RATE_RPS * s * 86400 / 1e6) for s in SCALES]
        print(f"{eng:<10} {vals[0]:>12.4f} {vals[1]:>12.4f} {vals[2]:>12.4f}")


if __name__ == "__main__":
    main()
