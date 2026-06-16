"""
Time-series-aware evaluation metrics for the online anomaly axis.

Point-wise Precision/Recall/F1 and ROC-AUC are not enough for time-series anomaly
detection: anomalies are ranges, overlapping sliding windows make point-wise F1
threshold-sensitive, and point-adjustment (PA) inflates scores so badly that a random
detector can match a real one (Kim et al. 2022). This module therefore adds:

  - AUC-PR (average precision), more honest than ROC-AUC under heavy class imbalance.
  - Range-based Precision/Recall (Tatbul et al. 2018, NeurIPS), which scores overlap
    between predicted and true anomaly *segments* with existence, size, position, and
    cardinality terms.
  - Detection latency: steps from each true event's onset to the first flag inside it
    (NAB-style early-detection view), plus the missed-event count.
  - Point-adjusted F1, computed ONLY so the thesis can report it next to the honest
    metrics and show how much it inflates -- never used as the headline number.

Everything here is pure (numpy/sklearn) and operates on per-series binary/score arrays,
so the same code scores the bus-GPS oracle (one series per H3 cell), the NAB public
benchmark (one series per file), and synthetic checks. A Doris-reading CLI at the bottom
aggregates over cells for a finished run.

References:
  Tatbul, Lee, Zdonik, Alam, Gottschlich. "Precision and Recall for Time Series." NeurIPS 2018.
  Kim, Choi, Yoon. "Towards a Rigorous Evaluation of Time-Series Anomaly Detection." AAAI 2022.
"""
from __future__ import annotations

import numpy as np


# ── range conversion ─────────────────────────────────────────────────────────
def to_ranges(binary) -> list[tuple[int, int]]:
    """Contiguous runs of 1 in a 0/1 sequence -> list of inclusive (start, end)."""
    b = np.asarray(binary).astype(int)
    if b.size == 0:
        return []
    edges = np.diff(np.concatenate(([0], b, [0])))
    starts = np.where(edges == 1)[0]
    ends = np.where(edges == -1)[0] - 1
    return list(zip(starts.tolist(), ends.tolist()))


# ── Tatbul et al. 2018 range-based precision / recall ────────────────────────
def _positional_weight(i: int, start: int, end: int, bias: str) -> float:
    """Positional bias delta over a range [start, end]; `i` is an absolute index."""
    n = end - start + 1
    if n <= 0:
        return 0.0
    if bias == "flat":
        return 1.0
    pos = i - start + 1  # 1..n
    if bias == "front":          # earlier positions weighted more (reward early detect)
        return float(n - pos + 1)
    if bias == "back":
        return float(pos)
    if bias == "middle":
        return float(pos) if pos <= n / 2 else float(n - pos + 1)
    return 1.0


def _overlap_size_reward(r: tuple[int, int], overlaps: list[tuple[int, int]],
                         bias: str) -> float:
    """Size/position reward of `overlaps` (intersection pieces) within range r."""
    start, end = r
    total = sum(_positional_weight(i, start, end, bias) for i in range(start, end + 1))
    if total == 0:
        return 0.0
    got = 0.0
    for (os, oe) in overlaps:
        for i in range(max(os, start), min(oe, end) + 1):
            got += _positional_weight(i, start, end, bias)
    return got / total


def _cardinality_factor(r: tuple[int, int], others: list[tuple[int, int]],
                        mode: str) -> float:
    """Penalise a true range being covered by many fragmented predicted ranges."""
    n_overlap = sum(1 for o in others if o[1] >= r[0] and o[0] <= r[1])
    if n_overlap <= 1 or mode == "one":
        return 1.0
    return 1.0 / n_overlap  # reciprocal (default)


def _range_score(targets: list[tuple[int, int]], others: list[tuple[int, int]],
                 alpha: float, bias: str, cardinality: str) -> float:
    """Generic range recall/precision: average over `targets` of
    alpha*existence + (1-alpha)*cardinality*size_reward against `others`."""
    if not targets:
        return 1.0 if not others else 0.0
    total = 0.0
    for t in targets:
        overlaps = [o for o in others if o[1] >= t[0] and o[0] <= t[1]]
        existence = 1.0 if overlaps else 0.0
        cf = _cardinality_factor(t, others, cardinality)
        size = _overlap_size_reward(t, overlaps, bias)
        total += alpha * existence + (1.0 - alpha) * cf * size
    return total / len(targets)


def range_prf(label, pred, alpha_recall: float = 0.0, bias: str = "flat",
              cardinality: str = "reciprocal") -> dict:
    """Range-based Precision/Recall/F1 (Tatbul 2018).

    alpha_recall: weight of the existence term in recall (0 = pure overlap; raise to
                  reward merely detecting that an event occurred). Precision uses alpha=0.
    bias: positional weighting ('flat' default; 'front' rewards early detection).
    """
    R = to_ranges(label)
    P = to_ranges(pred)
    recall = _range_score(R, P, alpha_recall, bias, cardinality)
    precision = _range_score(P, R, 0.0, bias, cardinality)
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    return {"range_precision": precision, "range_recall": recall, "range_f1": f1,
            "n_true_ranges": len(R), "n_pred_ranges": len(P)}


# ── detection latency (NAB-style early-detection view) ───────────────────────
def detection_latency(label, pred) -> dict:
    """For each true event (contiguous label run), steps from onset to first flag
    that overlaps it. Missed events (no overlapping flag) are counted, not averaged in.

    Returns latencies (in steps) for detected events plus detected/missed counts.
    """
    R = to_ranges(label)
    p = np.asarray(pred).astype(int)
    lats, missed = [], 0
    for (s, e) in R:
        idx = np.where(p[s:e + 1] == 1)[0]
        if idx.size:
            lats.append(int(idx[0]))   # first flag offset within the event
        else:
            missed += 1
    return {"latencies": lats, "n_events": len(R),
            "n_detected": len(lats), "n_missed": missed,
            "mean_latency": float(np.mean(lats)) if lats else None,
            "median_latency": float(np.median(lats)) if lats else None}


# ── point-wise + threshold-free + point-adjusted ─────────────────────────────
def point_metrics(label, pred) -> dict:
    y = np.asarray(label).astype(int)
    p = np.asarray(pred).astype(int)
    tp = int(np.sum((p == 1) & (y == 1)))
    fp = int(np.sum((p == 1) & (y == 0)))
    fn = int(np.sum((p == 0) & (y == 1)))
    tn = int(np.sum((p == 0) & (y == 0)))
    prec = tp / (tp + fp) if (tp + fp) else None
    rec = tp / (tp + fn) if (tp + fn) else None
    f1 = (2 * prec * rec / (prec + rec)) if (prec and rec) else None
    return {"tp": tp, "fp": fp, "fn": fn, "tn": tn,
            "precision": prec, "recall": rec, "f1": f1}


def threshold_free(label, score) -> dict:
    """ROC-AUC and AUC-PR (average precision). Undefined with a single class."""
    y = np.asarray(label).astype(int)
    s = np.asarray(score, dtype=float)
    if len(np.unique(y)) < 2:
        return {"roc_auc": None, "auc_pr": None}
    from sklearn.metrics import roc_auc_score, average_precision_score
    return {"roc_auc": float(roc_auc_score(y, s)),
            "auc_pr": float(average_precision_score(y, s))}


def point_adjusted_f1(label, pred) -> float | None:
    """Point-adjusted F1 (Xu 2018 protocol): if any point in a true event is flagged,
    the whole event counts as detected. Reported ONLY to demonstrate its inflation
    (Kim 2022); never the headline metric.
    """
    y = np.asarray(label).astype(int)
    p = np.asarray(pred).astype(int).copy()
    for (s, e) in to_ranges(y):
        if p[s:e + 1].any():
            p[s:e + 1] = 1
    return point_metrics(y, p)["f1"]


def evaluate_series(label, pred, score=None, **range_kw) -> dict:
    """All metrics for one series. `score` enables ROC-AUC / AUC-PR."""
    out = {}
    out.update(point_metrics(label, pred))
    out.update(range_prf(label, pred, **range_kw))
    out.update(detection_latency(label, pred))
    out["pa_f1"] = point_adjusted_f1(label, pred)
    if score is not None:
        out.update(threshold_free(label, score))
    return out


def aggregate_series(per_series: list[dict]) -> dict:
    """Pool metrics across many series (cells/files). Point + AUC pooled by mean over
    series that define them; range metrics micro-averaged via summed range counts is
    unstable, so we macro-average range_f1 and detection latency over series."""
    def mean_of(key):
        vals = [d[key] for d in per_series if d.get(key) is not None]
        return float(np.mean(vals)) if vals else None
    lat_all = [l for d in per_series for l in d.get("latencies", [])]
    n_events = sum(d.get("n_events", 0) for d in per_series)
    n_missed = sum(d.get("n_missed", 0) for d in per_series)
    return {
        "n_series": len(per_series),
        "precision": mean_of("precision"), "recall": mean_of("recall"),
        "f1": mean_of("f1"), "pa_f1": mean_of("pa_f1"),
        "roc_auc": mean_of("roc_auc"), "auc_pr": mean_of("auc_pr"),
        "range_precision": mean_of("range_precision"),
        "range_recall": mean_of("range_recall"), "range_f1": mean_of("range_f1"),
        "n_events": n_events, "n_missed": n_missed,
        "mean_latency": float(np.mean(lat_all)) if lat_all else None,
        "median_latency": float(np.median(lat_all)) if lat_all else None,
    }


# ── Doris CLI: score a finished run from cell_anomalies x speed_anomaly_oracle ─
def _score_doris_run(run_id: str, slice_name: str) -> dict:
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent))
    import pymysql
    from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT p.cell_id, p.window_end, p.score,
                       CAST(p.is_anomaly AS SIGNED) AS pred,
                       CAST(o.label AS SIGNED)      AS label
                FROM ufms.cell_anomalies p
                JOIN ufms.speed_anomaly_oracle o
                  ON o.window_end=p.window_end AND o.cell_id=p.cell_id AND o.slice=%s
                WHERE p.run_id=%s
                ORDER BY p.cell_id, p.window_end
            """, (slice_name, run_id))
            rows = cur.fetchall()
    finally:
        conn.close()

    from collections import defaultdict
    series = defaultdict(lambda: {"label": [], "pred": [], "score": []})
    for r in rows:
        s = series[r["cell_id"]]
        s["label"].append(int(r["label"])); s["pred"].append(int(r["pred"]))
        s["score"].append(float(r["score"]))
    per = [evaluate_series(v["label"], v["pred"], v["score"]) for v in series.values()]
    agg = aggregate_series(per)
    agg["run_id"] = run_id
    return agg


def _write_ts_results(agg: dict, run_id: str, slice_name: str) -> bool:
    """Stream the aggregate into ufms.anomaly_ts_results (engine/detector/threshold
    parsed back from anomaly_results for this run)."""
    import sys
    from pathlib import Path
    sys.path.insert(0, str(Path(__file__).parent.parent))
    import pymysql
    from stackie.common import (DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
                                stream_load)
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT engine,detector,threshold FROM anomaly_results "
                        "WHERE run_id=%s", (run_id,))
            meta = cur.fetchone() or {}
    finally:
        conn.close()
    row = {
        "run_id": run_id, "engine": meta.get("engine"), "detector": meta.get("detector"),
        "threshold": meta.get("threshold"), "slice": slice_name,
        "precision_val": agg.get("precision"), "recall_val": agg.get("recall"),
        "f1": agg.get("f1"), "pa_f1": agg.get("pa_f1"), "roc_auc": agg.get("roc_auc"),
        "auc_pr": agg.get("auc_pr"), "range_precision": agg.get("range_precision"),
        "range_recall": agg.get("range_recall"), "range_f1": agg.get("range_f1"),
        "n_events": agg.get("n_events"), "n_missed": agg.get("n_missed"),
        "mean_latency": agg.get("mean_latency"), "median_latency": agg.get("median_latency"),
    }
    row = {k: v for k, v in row.items() if v is not None}
    return stream_load("anomaly_ts_results", [row])


def main():
    import argparse, json
    ap = argparse.ArgumentParser(description="Time-series anomaly metrics for a run")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--slice", default="medium")
    ap.add_argument("--write", action="store_true",
                    help="stream_load the aggregate into ufms.anomaly_ts_results")
    args = ap.parse_args()
    agg = _score_doris_run(args.run_id, args.slice)
    print(json.dumps(agg, indent=2))
    if args.write:
        ok = _write_ts_results(agg, args.run_id, args.slice)
        print(f"[ts-metrics] anomaly_ts_results write: {'ok' if ok else 'FAILED'}")


if __name__ == "__main__":
    main()
