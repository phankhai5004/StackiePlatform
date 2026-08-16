#!/usr/bin/env python3
"""
Fig-cost-4: Pareto frontier — x=relative p99 latency (ms), y=$/1M events.
Relative latency = e2e_p99_ms - global_min(e2e_p99_ms) to remove 30B-ms
historical replay offset (GPS 2025 data processed in 2026 epoch).
Points: engine × algo combinations (aws_ondemand, medium slice).
Output: figures/COST/fig_cost_4_pareto.pdf
"""

from pathlib import Path

import pymysql
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.patheffects as pe

DORIS_FE, DORIS_PORT = "stackie1", 9030
DORIS_USER, DORIS_PASS = "root", "Stackie@DATN253"
OUT = str(Path(__file__).resolve().parents[1] / "figures" / "COST")
Path(OUT).mkdir(parents=True, exist_ok=True)

ENG_MARKERS = {"python": "o", "flink": "s", "spark": "^"}
ENG_COLORS  = {"python": "#4CAF50", "flink": "#2196F3", "spark": "#F44336"}
ENG_LABELS  = {"python": "Python", "flink": "Flink", "spark": "Spark"}
ALGO_SIZES  = {"exact": 80, "ss": 60, "cms": 60, "mg": 60, "lc": 60}


def query(sql):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms", charset="utf8mb4",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()


def fetch_data():
    """Cost per engine×algo (window=300 measured runs) joined to per-engine
    p99 latency from the dedicated real-time latency sweep (window=10,
    PRODUCER_REALTIME). Latency is ~algo-independent (all sketches update in
    O(1)), so a single per-engine value is applied to every algo of that
    engine."""
    cost = pd.DataFrame(query("""
        SELECT cr.engine, cr.algo, cr.epsilon,
               AVG(cr.cost_per_1m_usd)  AS avg_cost_per_1m
        FROM cost_results cr
        JOIN bench_results br USING(run_id)
        WHERE cr.source_table = 'bench_results'
          AND br.slice = 'medium'
          AND cr.pricing_profile = 'aws_ondemand'
          AND cr.cost_per_1m_usd IS NOT NULL
          AND cr.notes LIKE 'MEASURED%'
          AND br.window_size_s = 300
        GROUP BY cr.engine, cr.algo, cr.epsilon
    """))
    lat = pd.DataFrame(query("""
        SELECT engine, AVG(e2e_p99_ms) AS p99_ms
        FROM bench_results
        WHERE window_size_s = 10
          AND e2e_p99_ms IS NOT NULL
        GROUP BY engine
    """))
    df = cost.merge(lat, on="engine", how="inner")
    df = df.rename(columns={"p99_ms": "avg_e2e_p99_ms"})
    return df


def is_pareto(points):
    """Return bool array marking Pareto-optimal points (min x AND min y)."""
    pareto = np.ones(len(points), dtype=bool)
    for i, (x, y) in enumerate(points):
        for j, (x2, y2) in enumerate(points):
            if i != j and x2 <= x and y2 <= y:
                pareto[i] = False
                break
    return pareto


def main():
    df = fetch_data()
    for c in ["avg_cost_per_1m", "avg_e2e_p99_ms"]:
        df[c] = pd.to_numeric(df[c], errors="coerce")

    df = df.dropna(subset=["avg_cost_per_1m", "avg_e2e_p99_ms"])

    fig, ax = plt.subplots(figsize=(9, 6))

    scatter_pts = []
    for _, r in df.iterrows():
        eng   = r["engine"]
        algo  = r["algo"]
        x     = r["avg_e2e_p99_ms"] / 1000  # ms → seconds
        y     = r["avg_cost_per_1m"]
        scatter_pts.append((x, y, eng, algo))

    pts_arr = np.array([(x, y) for x, y, _, _ in scatter_pts])
    if len(pts_arr) > 0:
        pareto_mask = is_pareto(pts_arr)
    else:
        pareto_mask = np.zeros(len(scatter_pts), dtype=bool)

    for i, (x, y, eng, algo) in enumerate(scatter_pts):
        ax.scatter(x, y,
                   marker=ENG_MARKERS.get(eng, "o"),
                   color=ENG_COLORS.get(eng, "gray"),
                   s=ALGO_SIZES.get(algo, 50),
                   alpha=0.75, zorder=3,
                   edgecolors="black" if pareto_mask[i] else "none",
                   linewidths=1.5 if pareto_mask[i] else 0)

    # Draw Pareto frontier line
    pareto_pts = sorted([(x, y) for (x, y, _, _), ok in zip(scatter_pts, pareto_mask) if ok],
                        key=lambda p: p[0])
    if len(pareto_pts) >= 2:
        px, py = zip(*pareto_pts)
        ax.step(px, py, where="post", color="gray", linestyle="--", alpha=0.6,
                linewidth=1.2, label="Pareto frontier")

    # Legend: engines
    for eng in ["python", "flink", "spark"]:
        ax.scatter([], [], marker=ENG_MARKERS[eng], color=ENG_COLORS[eng],
                   s=60, label=ENG_LABELS[eng])
    # Legend: algo style (filled = sketch, larger = exact)
    ax.scatter([], [], marker="o", color="gray", s=80, label="exact (baseline)")
    ax.scatter([], [], marker="o", color="gray", s=60, alpha=0.5, label="sketch algo")

    ax.legend(fontsize=9, loc="upper right")
    ax.set_xlabel("p99 End-to-End Latency (seconds, real-time replay)", fontsize=10)
    ax.set_ylabel("Cost per 1M Events (USD, aws_ondemand)", fontsize=10)
    ax.yaxis.set_major_formatter(plt.FuncFormatter(lambda v, _: f"${v:.4f}"))
    ax.set_title("Fig-cost-4: Pareto Frontier — Latency vs Cost per 1M Events", fontsize=12)
    ax.grid(alpha=0.3)

    ax.annotate(
        "Latency from dedicated real-time sweep (event_t=now, 10 s window);\n"
        "per-engine p99 applied across that engine's algorithms.",
        xy=(0.01, 0.01), xycoords="axes fraction", fontsize=7,
        color="gray", va="bottom"
    )

    plt.tight_layout()
    out = f"{OUT}/fig_cost_4_pareto.pdf"
    plt.savefig(out)
    plt.close()
    print(f"Saved: {out}")
    print(f"Points plotted: {len(scatter_pts)}, Pareto-optimal: {pareto_mask.sum()}")


if __name__ == "__main__":
    main()
