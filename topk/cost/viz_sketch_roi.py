#!/usr/bin/env python3
"""
Fig-cost-3: Heatmap — sketch accuracy (ARE) per algo × engine matrix.
Cell text: ARE value + $/1M cost.
Note: $/1M cost is uniform within engine (fixed parallelism/runtime nominal model;
      state_mb not measured). Sketch advantage is in accuracy, not cost at this scale.
Tab-cost-3: CSV of accuracy-cost table (algo × ε × engine).
Output: figures/COST/fig_cost_3_roi_heatmap.pdf
        figures/COST/tab_cost_3_roi.csv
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


def query(sql):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms", charset="utf8mb4",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def fetch_data():
    rows = query("""
        SELECT cr.engine, cr.algo, cr.epsilon,
               AVG(cr.cost_per_1m_usd)   AS avg_cost_per_1m,
               AVG(br.are)               AS avg_are,
               AVG(br.precision_at_k)    AS avg_precision,
               AVG(br.state_mb)          AS avg_state_mb,
               COUNT(*)                  AS n
        FROM cost_results cr
        JOIN bench_results br USING(run_id)
        WHERE cr.source_table = 'bench_results'
          AND br.slice = 'medium'
          AND cr.pricing_profile = 'aws_ondemand'
          AND cr.cost_per_1m_usd IS NOT NULL
          AND cr.notes LIKE 'MEASURED%'
          AND br.window_size_s = 300
        GROUP BY cr.engine, cr.algo, cr.epsilon
        ORDER BY cr.engine, cr.algo, cr.epsilon
    """)
    return pd.DataFrame(rows)


def build_tab_cost_3(df):
    """Tab-cost-3: per-row accuracy + cost + measured sketch state, by engine/algo/eps."""
    tab = df[["engine", "algo", "epsilon", "avg_cost_per_1m", "avg_are",
              "avg_precision", "avg_state_mb", "n"]].copy()
    tab.columns = ["engine", "algo", "epsilon", "cost_per_1m_usd_aws",
                   "avg_are", "avg_precision_at_k", "state_mb", "n_reps"]
    return tab


def fig_cost_3b_state(df):
    """Bar: measured sketch state footprint (MB) per algo — Python baseline.

    Headline Q3 finding: at medium-slice cardinality the Count-Min array dwarfs
    every other summary, and the exact baseline is actually the leanest — sketch
    memory ROI is negative below cardinality ≈ capacity.
    """
    d = df[df["engine"] == "python"].copy()
    d["avg_state_mb"] = pd.to_numeric(d["avg_state_mb"], errors="coerce")
    # One value per algo (collapse ε for ss; pick the baseline-ε row if many).
    agg = d.groupby("algo")["avg_state_mb"].mean().dropna()
    ALGO_ORDER = ["exact", "mg", "lc", "ss", "cms"]
    algos = [a for a in ALGO_ORDER if a in agg.index]
    vals  = [agg[a] for a in algos]

    fig, ax = plt.subplots(figsize=(7, 4.5))
    bars = ax.bar(algos, vals, color="#4C72B0", alpha=0.88)
    ax.set_ylabel("Peak sketch state (MB)", fontsize=11)
    ax.set_xlabel("Algorithm", fontsize=11)
    ax.set_title("Fig-cost-3b: Measured Sketch Memory Footprint (Python, medium slice)",
                 fontsize=11)
    ax.grid(axis="y", alpha=0.3)
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width()/2, v, f"{v:.0f}",
                ha="center", va="bottom", fontsize=9)
    plt.tight_layout()
    out = f"{OUT}/fig_cost_3b_state_mb.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")


def fig_cost_3(df):
    """
    Heatmap with ARE as color (lower=better).
    Rows: algo × ε (sorted by algo type then eps).
    Cols: engine.
    Cell annotation: ARE value + cost.
    Note: cost is uniform within engine (nominal model, state_mb not measured).
    """
    for c in ["avg_cost_per_1m", "avg_are", "avg_precision"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    ALGO_ORDER = ["exact", "ss", "cms", "mg", "lc"]
    ENG_ORDER  = ["python", "flink", "spark"]
    ENG_LABELS = {"python": "Python", "flink": "Flink", "spark": "Spark"}

    # Build ordered row keys
    algo_eps_keys = []
    for algo in ALGO_ORDER:
        sub = df[df["algo"] == algo]
        if sub.empty:
            continue
        if algo == "exact":
            algo_eps_keys.append((algo, None))
        else:
            for eps in sorted(sub["epsilon"].dropna().unique()):
                algo_eps_keys.append((algo, eps))

    n_rows = len(algo_eps_keys)
    n_cols = len(ENG_ORDER)
    are_data  = np.full((n_rows, n_cols), np.nan)
    cost_data = np.full((n_rows, n_cols), np.nan)

    for i, (algo, eps) in enumerate(algo_eps_keys):
        for j, eng in enumerate(ENG_ORDER):
            if eps is None:
                sub = df[(df["engine"] == eng) & (df["algo"] == algo)]
            else:
                sub = df[(df["engine"] == eng) & (df["algo"] == algo) & (df["epsilon"] == eps)]
            if not sub.empty:
                are_data[i, j]  = float(sub["avg_are"].mean()) if not pd.isna(sub["avg_are"].mean()) else np.nan
                cost_data[i, j] = float(sub["avg_cost_per_1m"].mean())

    row_labels = [
        f"exact" if algo == "exact" else f"{algo}  ε={eps}"
        for algo, eps in algo_eps_keys
    ]

    fig, ax = plt.subplots(figsize=(8, max(6, n_rows * 0.5)))
    # Color by ARE (lower=better, use green-red reversed)
    cmap = plt.cm.RdYlGn_r
    # Clamp ARE display: 0 = perfect, 1 = bad; exact should be 0
    vmin, vmax = 0, 0.5
    im = ax.imshow(np.where(np.isnan(are_data), -1, are_data),
                   aspect="auto", cmap=cmap, vmin=vmin, vmax=vmax)
    cb = plt.colorbar(im, ax=ax, label="Avg. ARE (lower = better)")
    cb.ax.set_ylabel("ARE (0=exact)", fontsize=9)

    ax.set_xticks(range(n_cols))
    ax.set_xticklabels([ENG_LABELS[e] for e in ENG_ORDER], fontsize=10)
    ax.set_yticks(range(n_rows))
    ax.set_yticklabels(row_labels, fontsize=9)

    for i in range(n_rows):
        for j in range(n_cols):
            are_v  = are_data[i, j]
            cost_v = cost_data[i, j]
            if not (np.isnan(are_v) and np.isnan(cost_v)):
                are_str  = f"ARE={are_v:.3f}" if not np.isnan(are_v) else "ARE=—"
                cost_str = f"${cost_v:.4f}" if not np.isnan(cost_v) else "—"
                bg = are_v if not np.isnan(are_v) else 0.5
                txt_color = "white" if bg > 0.35 else "black"
                ax.text(j, i, f"{are_str}\n{cost_str}", ha="center", va="center",
                        fontsize=7, color=txt_color)

    ax.set_title(
        "Fig-cost-3: Sketch Accuracy vs Cost per 1M Events\n"
        "(ARE colour: lower=better; cost uniform within engine — nominal CPU model)",
        fontsize=10
    )
    plt.tight_layout()
    out = f"{OUT}/fig_cost_3_roi_heatmap.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")


def main():
    df = fetch_data()
    print(f"Loaded {len(df)} grouped rows")

    tab = build_tab_cost_3(df)
    csv_path = f"{OUT}/tab_cost_3_roi.csv"
    tab.to_csv(csv_path, index=False)
    print(f"Saved: {csv_path}")

    print("\nTab-cost-3 preview:")
    print(tab.sort_values(["engine", "algo", "epsilon"]).to_string(index=False))

    fig_cost_3(df)
    fig_cost_3b_state(df)
    print("Done.")


if __name__ == "__main__":
    main()
