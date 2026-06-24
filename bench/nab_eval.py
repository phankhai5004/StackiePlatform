"""
B1: validate the online detectors on the Numenta Anomaly Benchmark (NAB).

NAB (Lavin & Ahmad 2015) is a recognized labeled benchmark for *streaming* anomaly
detection: 58 real and artificial univariate series with hand-labeled anomaly windows.
Running our detectors here removes the circularity of the self-defined bus-GPS oracle,
the detectors are scored against ground truth they did not help define, and shows
whether they are competitive independent of our data and of the streaming engine
(this runs offline, directly on `stackie.detectors`).

Protocol: prequential (for each point, score() then update()), exactly as on the bus
stream. Each series is scaled causally from a warmup prefix so no future information
leaks: z-standardized for the z-score / Page-Hinkley detectors, min-max [0,1] for the
Half-Space Trees model (it needs bounded features). Scored with bench/anomaly_ts_metrics
(range-based PR, AUC-PR, detection latency, point-wise, and the inflated point-adjusted
F1 for the discussion).

Usage:
    uv run python bench/nab_eval.py --nab-dir data/NAB [--out results/nab/nab_results.csv]
"""
from __future__ import annotations

import argparse
import csv
import json
import sys
from pathlib import Path

import numpy as np

sys.path.insert(0, str(Path(__file__).parent.parent))
sys.path.insert(0, str(Path(__file__).parent))

from stackie.detectors import make_detector
from anomaly_ts_metrics import evaluate_series, aggregate_series

DETECTORS = ["ewma_z", "welford_z", "hst", "pagehinkley",
             "adwin", "holt_winters", "quantile", "loda"]
MINMAX_DETECTORS = {"hst"}   # need bounded [0,1] feature; others use z-standardization


def load_series(csv_path: Path):
    ts, val = [], []
    with open(csv_path) as f:
        r = csv.DictReader(f)
        for row in r:
            ts.append(row["timestamp"])
            val.append(float(row["value"]))
    return ts, np.asarray(val, dtype=float)


def labels_from_windows(ts: list[str], windows: list[list[str]]) -> np.ndarray:
    y = np.zeros(len(ts), dtype=int)
    if not windows:
        return y
    tset = {t: i for i, t in enumerate(ts)}
    # window bounds are timestamps present in the series
    idx = {t: i for i, t in enumerate(ts)}
    for (a, b) in windows:
        ia = idx.get(a); ib = idx.get(b)
        if ia is None or ib is None:
            # fall back to lexicographic timestamp comparison (NAB ts are sortable)
            for i, t in enumerate(ts):
                if a <= t <= b:
                    y[i] = 1
        else:
            y[ia:ib + 1] = 1
    return y


def run_detector(algo: str, values: np.ndarray, warmup_frac: float = 0.15):
    """Prequential run with causal per-series scaling. Returns (pred[], score[])."""
    n = len(values)
    w = max(20, int(n * warmup_frac))
    warm = values[:w]
    if algo in MINMAX_DETECTORS:
        vmin, vmax = float(np.min(warm)), float(np.max(warm))
        rng = (vmax - vmin) or 1.0
        scale = lambda v: min(1.0, max(0.0, (v - vmin) / rng))
        det = make_detector(algo, speed_max=1.0)
    else:
        mu, sd = float(np.mean(warm)), float(np.std(warm)) or 1.0
        scale = lambda v: (v - mu) / sd
        det = make_detector(algo)
    preds = np.zeros(n, dtype=int)
    scores = np.zeros(n, dtype=float)
    for i, v in enumerate(values):
        x = scale(v)
        scores[i] = det.score(x)
        preds[i] = 1 if det.is_anomaly(x) else 0
        det.update(x)
    return preds, scores


def main():
    ap = argparse.ArgumentParser(description="Evaluate detectors on NAB")
    ap.add_argument("--nab-dir", default="data/NAB")
    ap.add_argument("--warmup-frac", type=float, default=0.15)
    ap.add_argument("--out", default="results/nab/nab_results.csv")
    ap.add_argument("--per-file-out", default="results/nab/nab_per_file.csv")
    args = ap.parse_args()

    nab = Path(args.nab_dir)
    windows = json.loads((nab / "labels" / "combined_windows.json").read_text())
    files = sorted(windows.keys())
    print(f"[nab] {len(files)} labeled series; detectors={DETECTORS}")

    per_detector = {a: [] for a in DETECTORS}
    per_file_rows = []
    for rel in files:
        csv_path = nab / "data" / rel
        if not csv_path.exists():
            continue
        ts, vals = load_series(csv_path)
        if len(vals) < 50:
            continue
        y = labels_from_windows(ts, windows[rel])
        for algo in DETECTORS:
            preds, scores = run_detector(algo, vals, args.warmup_frac)
            m = evaluate_series(y, preds, scores)
            m["file"] = rel
            m["detector"] = algo
            m["n_points"] = len(y)
            m["n_pos"] = int(y.sum())
            per_detector[algo].append(m)
            per_file_rows.append(m)

    # aggregate per detector
    print(f"\n{'detector':12s} {'f1':>6} {'auc_pr':>7} {'roc':>6} "
          f"{'rng_f1':>7} {'pa_f1':>6} {'mean_lat':>8} {'missed':>6}")
    agg_rows = []
    for algo in DETECTORS:
        a = aggregate_series(per_detector[algo])
        a["detector"] = algo
        agg_rows.append(a)
        def g(k):
            v = a.get(k); return f"{v:.3f}" if isinstance(v, float) else " n/a "
        print(f"{algo:12s} {g('f1'):>6} {g('auc_pr'):>7} {g('roc_auc'):>6} "
              f"{g('range_f1'):>7} {g('pa_f1'):>6} {g('mean_latency'):>8} "
              f"{a.get('n_missed',0):>6}")

    # write CSVs
    outp = Path(args.out); outp.parent.mkdir(parents=True, exist_ok=True)
    cols = ["detector", "n_series", "precision", "recall", "f1", "pa_f1", "roc_auc",
            "auc_pr", "range_precision", "range_recall", "range_f1", "n_events",
            "n_missed", "mean_latency", "median_latency"]
    with open(outp, "w", newline="") as f:
        wtr = csv.DictWriter(f, fieldnames=cols, extrasaction="ignore")
        wtr.writeheader()
        for r in agg_rows:
            wtr.writerow(r)
    pf = Path(args.per_file_out)
    fcols = ["detector", "file", "n_points", "n_pos", "precision", "recall", "f1",
             "pa_f1", "roc_auc", "auc_pr", "range_f1", "n_events", "n_missed",
             "mean_latency"]
    with open(pf, "w", newline="") as f:
        wtr = csv.DictWriter(f, fieldnames=fcols, extrasaction="ignore")
        wtr.writeheader()
        for r in per_file_rows:
            wtr.writerow(r)
    print(f"\n[nab] wrote {outp} and {pf}")


if __name__ == "__main__":
    main()
