"""
Compute accuracy + latency metrics for a completed bench run, then write
one complete row to ufms.bench_results via stream_load.

Called by bench/run.sh at the end of each run:
    uv run python bench/compute_metrics.py \
        --run-id <run_id> --engine <e> --algo <a> \
        --epsilon <eps> --k <K> --slice <s> \
        --rate <rps> --par <p> --seed <n> \
        --ts-start <epoch_s> --ts-end <epoch_s>

Writes exactly one row. Safe to re-run (stream_load with unique label).
"""
import argparse
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pymysql

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S,
    stream_load,
)


def query(sql: str, args=()) -> list[dict]:
    conn = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="ufms",
        cursorclass=pymysql.cursors.DictCursor,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()
    finally:
        conn.close()


def compute_accuracy(run_id: str, slice_name: str, k: int) -> dict:
    """
    Aggregate P@K, recall@K, ARE in Doris SQL (single query, no Python loops).
    Kendall tau skipped per-run (compute offline from bench_results later).
    """
    rows = query("""
        SELECT
            AVG(hit_frac)   AS precision_at_k,
            AVG(hit_frac)   AS recall_at_k,
            AVG(are_val)    AS are
        FROM (
            SELECT
                p.window_end,
                COUNT(o.cell_id) * 1.0 / %s          AS hit_frac,
                AVG(CASE WHEN o.cell_id IS NOT NULL
                    THEN ABS(p.approx_cnt - o.exact_cnt) * 1.0
                         / NULLIF(o.exact_cnt, 0)
                    ELSE NULL END)                     AS are_val
            FROM ufms.topk_cells p
            LEFT JOIN ufms.topk_oracle o
                ON  o.window_end = p.window_end
                AND o.cell_id    = p.cell_id
                AND o.slice      = %s
                AND o.rank      <= %s
            WHERE p.run_id = %s
              AND p.rank   <= %s
              -- Score only fully-formed windows the oracle defines. The engines
              -- also emit the leading/trailing partial windows (first/last
              -- WINDOW_SIZE_S), which the oracle omits; counting those as misses
              -- understated P@K (e.g. exact scored 0.9995 instead of 1.0).
              AND p.window_end >= (SELECT MIN(window_end) FROM ufms.topk_oracle WHERE slice = %s)
              AND p.window_end <= (SELECT MAX(window_end) FROM ufms.topk_oracle WHERE slice = %s)
            GROUP BY p.window_end
        ) t
    """, (k, slice_name, k, run_id, k, slice_name, slice_name))

    if not rows or rows[0]["precision_at_k"] is None:
        print(f"[metrics] WARNING: no topk_cells rows for run_id={run_id}", file=sys.stderr)
        return {"precision_at_k": None, "recall_at_k": None,
                "are": None, "kendall_tau": None}

    r = rows[0]
    pak = float(r["precision_at_k"]) if r["precision_at_k"] is not None else None
    are = float(r["are"])            if r["are"]            is not None else None
    return {
        "precision_at_k": pak,
        "recall_at_k":    pak,  # symmetric for top-K with oracle of same size
        "are":            are,
        "kendall_tau":    None,  # computed offline
    }


def compute_latency(run_id: str) -> dict:
    """p50/p95/p99 of true e2e latency (sink_wall − producer ingest_t) in ms.

    Uses the per-window latency_ms written by the engines (= emit wall-clock
    minus the latest producer emit_t in the window). This replaces the old
    (emit_t − window_end) formula, which measured the historical-replay age
    (2026 wall vs 2025 event-time ≈ 3e10 ms) rather than processing delay.
    """
    rows = query("""
        SELECT
            PERCENTILE_APPROX(latency_ms, 0.50) AS p50,
            PERCENTILE_APPROX(latency_ms, 0.95) AS p95,
            PERCENTILE_APPROX(latency_ms, 0.99) AS p99,
            COUNT(DISTINCT window_end) AS windows_emitted
        FROM ufms.topk_cells
        WHERE run_id = %s
          AND latency_ms IS NOT NULL
    """, (run_id,))
    r = rows[0] if rows else {}
    return {
        "e2e_p50_ms":       float(r["p50"]) if r.get("p50") is not None else None,
        "e2e_p95_ms":       float(r["p95"]) if r.get("p95") is not None else None,
        "e2e_p99_ms":       float(r["p99"]) if r.get("p99") is not None else None,
        "windows_emitted":  int(r["windows_emitted"]) if r.get("windows_emitted") else 0,
    }


def get_commit_hash() -> str:
    try:
        return subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], text=True
        ).strip()
    except Exception:
        return "unknown"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id",   required=True)
    ap.add_argument("--engine",   required=True)
    ap.add_argument("--algo",     required=True)
    ap.add_argument("--epsilon",  type=float, required=True)
    ap.add_argument("--k",        type=int,   required=True)
    ap.add_argument("--slice",    required=True)
    ap.add_argument("--rate",     type=int,   required=True)
    ap.add_argument("--par",      type=int,   default=12)
    ap.add_argument("--seed",     type=int,   default=0)
    ap.add_argument("--ts-start", type=int,   required=True, dest="ts_start")
    ap.add_argument("--ts-end",   type=int,   required=True, dest="ts_end")
    ap.add_argument("--records-in",  type=int, default=0, dest="records_in")
    ap.add_argument("--records-out", type=int, default=0, dest="records_out")
    ap.add_argument("--cpu-pct-avg", type=float, default=None, dest="cpu_pct_avg")
    ap.add_argument("--rss-mb-avg",  type=float, default=None, dest="rss_mb_avg")
    ap.add_argument("--rss-mb-max",  type=float, default=None, dest="rss_mb_max")
    ap.add_argument("--state-mb",    type=float, default=None, dest="state_mb")
    args = ap.parse_args()

    print(f"[metrics] run_id={args.run_id} engine={args.engine} algo={args.algo} "
          f"ε={args.epsilon} K={args.k} slice={args.slice} rate={args.rate}")

    acc  = compute_accuracy(args.run_id, args.slice, args.k)
    lat  = compute_latency(args.run_id)
    elapsed = args.ts_end - args.ts_start
    proc_rate = args.records_in / elapsed if elapsed > 0 else None

    row = {
        "run_id":          args.run_id,
        "angle":           6,
        "engine":          args.engine,
        "algo":            args.algo,
        "epsilon":         args.epsilon,
        "k":               args.k,
        "slice":           args.slice,
        "parallelism":     args.par,
        "rate_rps":        args.rate,
        "window_size_s":   WINDOW_SIZE_S,
        "slide_size_s":    SLIDE_SIZE_S,
        "ts_start":        args.ts_start,
        "ts_end":          args.ts_end,
        "records_in":      args.records_in,
        "records_out":     lat["windows_emitted"],
        "processing_rate": proc_rate,
        "e2e_p50_ms":      lat["e2e_p50_ms"],
        "e2e_p95_ms":      lat["e2e_p95_ms"],
        "e2e_p99_ms":      lat["e2e_p99_ms"],
        "precision_at_k":  acc["precision_at_k"],
        "recall_at_k":     acc["recall_at_k"],
        "are":             acc["are"],
        "kendall_tau":     acc["kendall_tau"],
        "cpu_pct_avg":     args.cpu_pct_avg,
        "rss_mb_avg":      args.rss_mb_avg,
        "state_mb":        args.state_mb,
        "seed":            args.seed,
        "commit_hash":     get_commit_hash(),
        "notes":           (f"bench_harness v3 measured-resources; watermark_s={int(WATERMARK_S)}"
                            + (f"; rss_mb_max={args.rss_mb_max:.1f}" if args.rss_mb_max is not None else "")),
    }

    # Strip None values (Doris stream_load sends nulls for missing keys anyway)
    row = {k: v for k, v in row.items() if v is not None}

    ok = stream_load("bench_results", [row])
    if ok:
        if acc['precision_at_k'] is not None:
            p95 = lat['e2e_p95_ms']
            p95s = f"{p95:.0f}ms" if p95 is not None else "n/a (batch)"
            print(f"[metrics] wrote row to bench_results: p@K={acc['precision_at_k']:.4f} "
                  f"ARE={acc['are']:.4f} p95={p95s}")
        else:
            print("[metrics] wrote row to bench_results (no accuracy — check topk_cells)")
    else:
        print("[metrics] ERROR: stream_load failed", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
