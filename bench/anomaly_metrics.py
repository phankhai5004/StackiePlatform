"""
Compute detection-quality + latency metrics for a completed anomaly run, then write
one row to ufms.anomaly_results. Counterpart of bench/compute_metrics.py.

Joins the streaming detector output (ufms.cell_anomalies) against the offline oracle
(ufms.speed_anomaly_oracle) on (window_end, cell_id), restricted to the busy cells the
oracle scored, and reports precision / recall / F1 / ROC-AUC plus e2e latency. The
systems columns (throughput / cpu / rss) are passed in by the harness.

Called by bench/run.sh at the end of each anomaly run:
    uv run python bench/anomaly_metrics.py \
        --run-id <run_id> --engine <e> --detector <d> --slice <s> \
        --rate <rps> --par <p> --ts-start <epoch_s> --ts-end <epoch_s> \
        --records-in <n> [--threshold <t>] [--cpu-pct-avg ...] [--rss-mb-avg ...]
"""
import argparse
import sys
from pathlib import Path

import pymysql

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    stream_load,
)


def query(sql: str, args=()) -> list[dict]:
    conn = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS, database="ufms",
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()
    finally:
        conn.close()


def confusion(run_id: str, slice_name: str) -> dict:
    """TP/FP/FN/TN over (window, cell) pairs the oracle scored for this slice."""
    rows = query("""
        SELECT
            SUM(CASE WHEN p.is_anomaly AND o.label         THEN 1 ELSE 0 END) AS tp,
            SUM(CASE WHEN p.is_anomaly AND NOT o.label     THEN 1 ELSE 0 END) AS fp,
            SUM(CASE WHEN NOT p.is_anomaly AND o.label     THEN 1 ELSE 0 END) AS fn,
            SUM(CASE WHEN NOT p.is_anomaly AND NOT o.label THEN 1 ELSE 0 END) AS tn
        FROM ufms.cell_anomalies p
        JOIN ufms.speed_anomaly_oracle o
            ON  o.window_end = p.window_end
            AND o.cell_id    = p.cell_id
            AND o.slice      = %s
        WHERE p.run_id = %s
    """, (slice_name, run_id))
    r = rows[0] if rows else {}
    return {k: int(r[k] or 0) for k in ("tp", "fp", "fn", "tn")}


def roc_auc(run_id: str, slice_name: str):
    """Threshold-free ROC-AUC of detector score vs oracle label."""
    rows = query("""
        SELECT p.score AS score, o.label AS label
        FROM ufms.cell_anomalies p
        JOIN ufms.speed_anomaly_oracle o
            ON  o.window_end = p.window_end
            AND o.cell_id    = p.cell_id
            AND o.slice      = %s
        WHERE p.run_id = %s
    """, (slice_name, run_id))
    if not rows:
        return None
    y = [int(r["label"]) for r in rows]
    s = [float(r["score"]) for r in rows]
    if len(set(y)) < 2:
        return None  # AUC undefined with a single class
    try:
        from sklearn.metrics import roc_auc_score
        return float(roc_auc_score(y, s))
    except Exception as e:
        print(f"[anomaly-metrics] roc_auc skipped: {e}", file=sys.stderr)
        return None


def latency(run_id: str) -> dict:
    rows = query("""
        SELECT
            PERCENTILE_APPROX(latency_ms, 0.50) AS p50,
            PERCENTILE_APPROX(latency_ms, 0.95) AS p95,
            PERCENTILE_APPROX(latency_ms, 0.99) AS p99
        FROM ufms.cell_anomalies
        WHERE run_id = %s AND latency_ms IS NOT NULL
    """, (run_id,))
    r = rows[0] if rows else {}
    f = lambda v: float(v) if v is not None else None
    return {"e2e_p50_ms": f(r.get("p50")), "e2e_p95_ms": f(r.get("p95")),
            "e2e_p99_ms": f(r.get("p99"))}


def safe_div(a, b):
    return a / b if b else None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id",    required=True)
    ap.add_argument("--engine",    required=True)
    ap.add_argument("--detector",  required=True)
    ap.add_argument("--threshold", type=float, default=None)
    ap.add_argument("--slice",     required=True)
    ap.add_argument("--rate",      type=int, default=0)
    ap.add_argument("--par",       type=int, default=12)
    ap.add_argument("--ts-start",  type=int, required=True, dest="ts_start")
    ap.add_argument("--ts-end",    type=int, required=True, dest="ts_end")
    ap.add_argument("--records-in",  type=int, default=0, dest="records_in")
    ap.add_argument("--cpu-pct-avg", type=float, default=None, dest="cpu_pct_avg")
    ap.add_argument("--rss-mb-avg",  type=float, default=None, dest="rss_mb_avg")
    ap.add_argument("--rss-mb-max",  type=float, default=None, dest="rss_mb_max")
    args = ap.parse_args()

    print(f"[anomaly-metrics] run_id={args.run_id} engine={args.engine} "
          f"detector={args.detector} slice={args.slice}")

    cm = confusion(args.run_id, args.slice)
    tp, fp, fn, tn = cm["tp"], cm["fp"], cm["fn"], cm["tn"]
    n_scored = tp + fp + fn + tn
    if n_scored == 0:
        print(f"[anomaly-metrics] WARNING: no joined rows for run_id={args.run_id} "
              "(check cell_anomalies + speed_anomaly_oracle).", file=sys.stderr)

    precision = safe_div(tp, tp + fp)
    recall    = safe_div(tp, tp + fn)
    f1 = (safe_div(2 * precision * recall, precision + recall)
          if precision and recall else None)
    auc = roc_auc(args.run_id, args.slice)
    lat = latency(args.run_id)
    elapsed = args.ts_end - args.ts_start
    throughput = safe_div(args.records_in, elapsed)

    row = {
        "run_id":        args.run_id,
        "engine":        args.engine,
        "detector":      args.detector,
        "threshold":     args.threshold,
        "slice":         args.slice,
        "rate_rps":      args.rate,
        "parallelism":   args.par,
        "precision_val": precision,
        "recall_val":    recall,
        "f1":            f1,
        "roc_auc":       auc,
        "n_pred":        tp + fp,
        "n_true":        tp + fn,
        "n_cells":       n_scored,
        "e2e_p50_ms":    lat["e2e_p50_ms"],
        "e2e_p95_ms":    lat["e2e_p95_ms"],
        "e2e_p99_ms":    lat["e2e_p99_ms"],
        "throughput_rps": throughput,
        "cpu_pct_avg":   args.cpu_pct_avg,
        "rss_mb_avg":    args.rss_mb_avg,
        "rss_mb_max":    args.rss_mb_max,
    }
    row = {k: v for k, v in row.items() if v is not None}

    if stream_load("anomaly_results", [row]):
        p = f"{precision:.4f}" if precision is not None else "n/a"
        r = f"{recall:.4f}"    if recall    is not None else "n/a"
        a = f"{auc:.4f}"       if auc       is not None else "n/a"
        print(f"[anomaly-metrics] wrote anomaly_results: P={p} R={r} AUC={a} "
              f"(tp={tp} fp={fp} fn={fn} tn={tn})")
    else:
        print("[anomaly-metrics] ERROR: stream_load failed", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
