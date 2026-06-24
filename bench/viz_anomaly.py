"""Figures for the online speed-anomaly axis.

Reads ufms.anomaly_results (written by bench/anomaly_metrics.py) and produces:
  (a) eval_anomaly_quality.pdf  - detector-sweep detection quality (P/R/F1/AUC)
  (b) eval_anomaly_pareto.pdf   - detection quality vs systems cost (throughput),
                                  one marker per (engine, detector)

Mirrors the other bench/viz_*.py scripts (matplotlib rcParams, pdf+png export).
"""
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean, stdev

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pymysql

sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "Anomaly"
FIG_DIR.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
    "legend.fontsize": 9, "pdf.fonttype": 42,
    "savefig.dpi": 150, "savefig.bbox": "tight",
})

DETECTOR_ORDER = ["ewma_z", "welford_z", "hst", "pagehinkley",
                  "adwin", "holt_winters", "quantile", "loda"]
DETECTOR_LABEL = {"ewma_z": "EWMA-z", "welford_z": "Welford-z",
                  "hst": "Half-Space Trees", "pagehinkley": "Page-Hinkley",
                  "adwin": "ADWIN", "holt_winters": "Holt-Winters",
                  "quantile": "Quantile", "loda": "LODA"}
ENGINE_COLOR = {"spark": "#E25822", "python": "#1f77b4", "flink": "#4CAF50"}


def fetch():
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT,
                           user=DORIS_USER, password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT engine, detector, precision_val, recall_val, f1, roc_auc,
                       throughput_rps, e2e_p95_ms, rss_mb_avg
                FROM anomaly_results
            """)
            return cur.fetchall()
    finally:
        conn.close()


def agg(rows, key, metric):
    """mean, std of `metric` grouped by `key` (a row->hashable fn)."""
    buckets = defaultdict(list)
    for r in rows:
        v = r.get(metric)
        if v is not None:
            buckets[key(r)].append(float(v))
    return {k: (mean(v), stdev(v) if len(v) > 1 else 0.0) for k, v in buckets.items()}


def plot_quality(rows):
    """Grouped bars: P/R/F1/AUC per detector (averaged over reps and engines)."""
    metrics = [("precision_val", "Precision"), ("recall_val", "Recall"),
               ("f1", "F1"), ("roc_auc", "ROC-AUC")]
    dets = [d for d in DETECTOR_ORDER
            if any(r["detector"] == d for r in rows)]
    if not dets:
        print("[viz_anomaly] no rows; skip quality plot")
        return

    import numpy as np
    x = np.arange(len(dets))
    w = 0.2
    fig, ax = plt.subplots(figsize=(8, 4))
    for i, (mkey, mlabel) in enumerate(metrics):
        a = agg(rows, lambda r: r["detector"], mkey)
        means = [a.get(d, (0, 0))[0] for d in dets]
        stds = [a.get(d, (0, 0))[1] for d in dets]
        ax.bar(x + (i - 1.5) * w, means, w, yerr=stds, capsize=3, label=mlabel)
    ax.set_xticks(x)
    ax.set_xticklabels([DETECTOR_LABEL.get(d, d) for d in dets])
    ax.set_ylabel("Score")
    ax.set_ylim(0, 1.05)
    ax.set_title("Detector sweep (A1): online speed-anomaly detection quality")
    ax.legend(ncol=4, loc="lower center", bbox_to_anchor=(0.5, 1.02), frameon=False)
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_quality.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_quality.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_quality.pdf")


def plot_pareto(rows):
    """Scatter: F1 (quality) vs throughput (systems cost), per (engine, detector)."""
    f1 = agg(rows, lambda r: (r["engine"], r["detector"]), "f1")
    tp = agg(rows, lambda r: (r["engine"], r["detector"]), "throughput_rps")
    keys = [k for k in f1 if k in tp]
    if not keys:
        print("[viz_anomaly] no joined quality/throughput rows; skip pareto")
        return

    fig, ax = plt.subplots(figsize=(7, 4.5))
    seen_engines = set()
    for (engine, detector) in keys:
        x = tp[(engine, detector)][0]
        y = f1[(engine, detector)][0]
        ax.scatter(x, y, s=70, color=ENGINE_COLOR.get(engine, "#777"),
                   edgecolors="k", linewidths=0.4,
                   label=engine if engine not in seen_engines else None)
        seen_engines.add(engine)
        ax.annotate(DETECTOR_LABEL.get(detector, detector), (x, y),
                    textcoords="offset points", xytext=(6, 4), fontsize=8)
    ax.set_xlabel("Throughput (events / second)")
    ax.set_ylabel("F1 (detection quality)")
    ax.set_title("Anomaly axis: detection quality vs throughput (A2)")
    ax.grid(alpha=0.3)
    ax.legend(title="engine", loc="best")
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_pareto.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_pareto.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_pareto.pdf")


def _query(sql):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchall()
    finally:
        conn.close()


def fetch_ts():
    try:
        return _query("SELECT engine,detector,f1,pa_f1,roc_auc,auc_pr,range_f1,"
                      "range_precision,range_recall,mean_latency FROM anomaly_ts_results")
    except Exception as e:
        print(f"[viz_anomaly] anomaly_ts_results unavailable: {e}")
        return []


def plot_metric_comparison(ts_rows):
    """Point-F1 vs range-F1 vs PA-F1 per detector: the point-adjustment-inflation view."""
    import numpy as np
    dets = [d for d in DETECTOR_ORDER if any(r["detector"] == d for r in ts_rows)]
    if not dets:
        print("[viz_anomaly] no ts rows; skip metric comparison")
        return
    series = [("f1", "point F1"), ("range_f1", "range F1 (Tatbul)"),
              ("auc_pr", "AUC-PR"), ("pa_f1", "point-adjusted F1 (inflated)")]
    x = np.arange(len(dets)); w = 0.2
    fig, ax = plt.subplots(figsize=(8.5, 4))
    for i, (mk, ml) in enumerate(series):
        a = agg(ts_rows, lambda r: r["detector"], mk)
        means = [a.get(d, (0, 0))[0] for d in dets]
        ax.bar(x + (i - 1.5) * w, means, w, label=ml,
               hatch="//" if mk == "pa_f1" else None)
    ax.set_xticks(x); ax.set_xticklabels([DETECTOR_LABEL.get(d, d) for d in dets])
    ax.set_ylabel("score"); ax.set_ylim(0, 1.0)
    ax.set_title("Honest vs inflated metrics: point-adjusted F1 (hatched) overstates quality")
    ax.legend(ncol=2, fontsize=8); ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_metrics.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_metrics.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_metrics.pdf")


def plot_latency(ts_rows):
    dets = [d for d in DETECTOR_ORDER if any(r["detector"] == d for r in ts_rows)]
    if not dets:
        return
    a = agg(ts_rows, lambda r: r["detector"], "mean_latency")
    means = [a.get(d, (None, 0))[0] for d in dets]
    if all(m is None for m in means):
        return
    fig, ax = plt.subplots(figsize=(6, 3.5))
    ax.bar([DETECTOR_LABEL.get(d, d) for d in dets],
           [m or 0 for m in means], color="#9C27B0")
    ax.set_ylabel("mean detection latency (windows)")
    ax.set_title("Detection latency per detector (lower = earlier alarm)")
    ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_latency.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_latency.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_latency.pdf")


def plot_roc_pr():
    """ROC + PR curves per detector from one representative run's score x oracle label."""
    try:
        from sklearn.metrics import roc_curve, precision_recall_curve
    except Exception:
        return
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10, 4.2))
    plotted = 0
    for det in DETECTOR_ORDER:
        runs = _query(f"SELECT run_id FROM anomaly_results WHERE detector='{det}' "
                      f"AND engine='spark' ORDER BY run_id DESC LIMIT 1")
        if not runs:
            continue
        rid = runs[0]["run_id"]
        rows = _query(f"""SELECT p.score s, CAST(o.label AS SIGNED) y
            FROM cell_anomalies p JOIN speed_anomaly_oracle o
              ON o.window_end=p.window_end AND o.cell_id=p.cell_id AND o.slice='medium'
            WHERE p.run_id='{rid}'""")
        y = [r["y"] for r in rows]; s = [float(r["s"]) for r in rows]
        if len(set(y)) < 2:
            continue
        fpr, tpr, _ = roc_curve(y, s)
        prec, rec, _ = precision_recall_curve(y, s)
        ax1.plot(fpr, tpr, lw=1.5, label=DETECTOR_LABEL.get(det, det))
        ax2.plot(rec, prec, lw=1.5, label=DETECTOR_LABEL.get(det, det))
        plotted += 1
    if not plotted:
        plt.close(); return
    ax1.plot([0, 1], [0, 1], "k--", lw=0.6)
    ax1.set_xlabel("false positive rate"); ax1.set_ylabel("true positive rate")
    ax1.set_title("(a) ROC"); ax1.legend(fontsize=8); ax1.grid(alpha=0.3)
    ax2.set_xlabel("recall"); ax2.set_ylabel("precision")
    ax2.set_title("(b) Precision-Recall"); ax2.legend(fontsize=8); ax2.grid(alpha=0.3)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_roc_pr.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_roc_pr.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_roc_pr.pdf")


def plot_nab():
    """External-validity panel from results/nab/nab_results.csv."""
    import csv
    p = ROOT / "results" / "nab" / "nab_results.csv"
    if not p.exists():
        print("[viz_anomaly] no NAB results; run bench/nab_eval.py")
        return
    import numpy as np
    rows = list(csv.DictReader(open(p)))
    dets = [r["detector"] for r in rows]
    metrics = [("f1", "F1"), ("auc_pr", "AUC-PR"), ("range_f1", "range F1"),
               ("pa_f1", "PA-F1 (inflated)")]
    x = np.arange(len(dets)); w = 0.2
    fig, ax = plt.subplots(figsize=(8, 4))
    for i, (mk, ml) in enumerate(metrics):
        vals = [float(r[mk]) if r.get(mk) not in (None, "") else 0 for r in rows]
        ax.bar(x + (i - 1.5) * w, vals, w, label=ml,
               hatch="//" if mk == "pa_f1" else None)
    ax.set_xticks(x)
    ax.set_xticklabels([DETECTOR_LABEL.get(d, d) for d in dets], fontsize=8)
    ax.set_ylabel("score"); ax.set_title("External validity: detectors on the NAB benchmark")
    ax.legend(ncol=2, fontsize=8); ax.grid(axis="y", alpha=0.3)
    plt.tight_layout()
    plt.savefig(FIG_DIR / "eval_anomaly_nab.pdf")
    plt.savefig(FIG_DIR / "eval_anomaly_nab.png", dpi=110)
    plt.close()
    print("Saved eval_anomaly_nab.pdf")


def main():
    rows = fetch()
    print(f"[viz_anomaly] {len(rows)} anomaly_results rows")
    ts_rows = fetch_ts()
    for fn, arg in [(plot_quality, rows), (plot_pareto, rows),
                    (plot_metric_comparison, ts_rows), (plot_latency, ts_rows)]:
        try:
            if arg:
                fn(arg)
        except Exception as e:
            print(f"[viz_anomaly] {fn.__name__} failed: {e}")
    for fn in (plot_roc_pr, plot_nab):
        try:
            fn()
        except Exception as e:
            print(f"[viz_anomaly] {fn.__name__} failed: {e}")


if __name__ == "__main__":
    main()
