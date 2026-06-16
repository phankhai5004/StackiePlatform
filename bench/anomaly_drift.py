"""
B2: concept-drift study for the online detectors.

The point batch models miss: a cell's "normal" speed is not stationary, it drifts across
the day (free-flowing at night, congested at rush hour). An online detector with
forgetting re-baselines and keeps a low false-positive rate through the drift; an
all-history detector does not. This script demonstrates that on real cells and uses
Page-Hinkley as an explicit drift detector.

It reuses the per-(window, cell) mean speeds the oracle already computed
(`speed_anomaly_oracle`), so no heavy `gps_raw` scan is needed: each busy cell's ordered
mean-speed series over the 7-day medium slice carries the diurnal drift directly.

Output: thesis_report/graphics/Anomaly/eval_anomaly_drift.{pdf,png} and a printed
summary of post-segment false-positive rate, adaptive (EWMA) vs all-history (Welford).

Usage:
    uv run python bench/anomaly_drift.py [--slice medium] [--n-cells 3]
"""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pymysql

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS
from stackie.detectors import make_detector

FIG = ROOT / "thesis_report" / "graphics" / "Anomaly"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.size": 9, "axes.titlesize": 10, "axes.labelsize": 9,
                     "legend.fontsize": 8, "pdf.fonttype": 42,
                     "savefig.dpi": 150, "savefig.bbox": "tight"})


def doris():
    return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)


def busiest_cells(slice_name: str, n: int) -> list[str]:
    conn = doris()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT cell_id, COUNT(*) nwin FROM speed_anomaly_oracle
                WHERE slice=%s GROUP BY cell_id ORDER BY nwin DESC LIMIT %s
            """, (slice_name, n))
            return [r["cell_id"] for r in cur.fetchall()]
    finally:
        conn.close()


def cell_series(slice_name: str, cell: str):
    conn = doris()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT window_end, mean_speed, CAST(label AS SIGNED) label
                FROM speed_anomaly_oracle WHERE slice=%s AND cell_id=%s
                ORDER BY window_end
            """, (slice_name, cell))
            rows = cur.fetchall()
    finally:
        conn.close()
    t = [r["window_end"] for r in rows]
    v = np.array([float(r["mean_speed"]) for r in rows])
    y = np.array([int(r["label"]) for r in rows])
    return t, v, y


def run_with_baseline(algo: str, values: np.ndarray):
    """Prequential run; also record the detector's internal mean (baseline) per step."""
    det = make_detector(algo)
    flags = np.zeros(len(values), dtype=int)
    base = np.full(len(values), np.nan)
    for i, x in enumerate(values):
        flags[i] = 1 if det.is_anomaly(x) else 0
        det.update(x)
        base[i] = getattr(det, "_mean", np.nan)
    return flags, base


def page_hinkley_points(values: np.ndarray) -> list[int]:
    """Indices where a two-sided Page-Hinkley fires (a fresh detector reset after each)."""
    pts = []
    det = make_detector("pagehinkley")
    for i, x in enumerate(values):
        if det.is_anomaly(x):
            pts.append(i)
            det = make_detector("pagehinkley")   # reset to find the next change point
        else:
            det.update(x)
    return pts


def fp_rate(flags: np.ndarray, label: np.ndarray) -> float:
    neg = label == 0
    return float(flags[neg].sum() / neg.sum()) if neg.sum() else float("nan")


def main():
    ap = argparse.ArgumentParser(description="Concept-drift study (B2)")
    ap.add_argument("--slice", default="medium")
    ap.add_argument("--n-cells", type=int, default=3, dest="n_cells")
    args = ap.parse_args()

    cells = busiest_cells(args.slice, args.n_cells)
    print(f"[drift] busiest cells: {cells}")

    fig, axes = plt.subplots(len(cells), 1, figsize=(9, 2.6 * len(cells)), squeeze=False)
    print(f"\n{'cell':16s} {'EWMA FP%':>9} {'Welford FP%':>12} {'PH drifts':>10}")
    for ax, cell in zip(axes[:, 0], cells):
        t, v, y = cell_series(args.slice, cell)
        x = np.arange(len(v))
        ef, eb = run_with_baseline("ewma_z", v)
        wf, wb = run_with_baseline("welford_z", v)
        ph = page_hinkley_points(v)

        ax.plot(x, v, color="#888", lw=0.6, label="mean speed")
        ax.plot(x, eb, color="#E25822", lw=1.2, label="EWMA baseline (adaptive)")
        ax.plot(x, wb, color="#1f77b4", lw=1.2, ls="--", label="Welford baseline (all-history)")
        ef_idx = np.where(ef == 1)[0]
        ax.scatter(ef_idx, v[ef_idx], s=8, color="#E25822", alpha=0.5, zorder=3)
        for p in ph:
            ax.axvline(p, color="green", lw=0.5, alpha=0.4)
        ax.set_title(f"cell {cell[:12]} - EWMA tracks diurnal drift; green = Page-Hinkley change points")
        ax.set_ylabel("km/h")
        ax.grid(alpha=0.25)
        print(f"{cell[:16]:16s} {100*fp_rate(ef,y):>9.2f} {100*fp_rate(wf,y):>12.2f} {len(ph):>10}")
    axes[0, 0].legend(loc="upper right", ncol=3)
    axes[-1, 0].set_xlabel("sliding window index (10 s slide over the 7-day slice)")
    fig.tight_layout()
    fig.savefig(FIG / "eval_anomaly_drift.pdf")
    fig.savefig(FIG / "eval_anomaly_drift.png", dpi=110)
    plt.close()
    print(f"\n[drift] saved {FIG/'eval_anomaly_drift.pdf'}")
    print("[drift] expectation: EWMA (adaptive) FP% < Welford (all-history) FP% if the "
          "cell drifts; Page-Hinkley points cluster at rush-hour onsets.")


if __name__ == "__main__":
    main()
