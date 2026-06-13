"""
Layer 3 — Doris Stream Load sink benchmark.

Tests:
  D1: batch size sweep — measures sink throughput at batch_rows in {500, 5000, 50000}
  D2: concurrency sweep — N parallel loaders writing to same table

Generates synthetic top-K rows targeting ufms.bench_sink_throughput
(ephemeral target table, dropped + recreated per run).

Per run:
  - generate N rows of synthetic top-K data
  - POST to Doris Stream Load in batches
  - measure: total rows / wall time = rows/s ; per-POST p50/p95/p99 latency
  - return CSV under results/doris/<run_id>.csv

Usage:
    uv run python bm_kafka_spark/bench_doris.py --test D1 --batch 5000 --rows 200000 --run-id d1_b5000_001
    uv run python bm_kafka_spark/bench_doris.py --test D2 --batch 5000 --rows 200000 --concurrency 3 --run-id d2_c3_001
"""
import argparse
import csv
import json
import random
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

import pymysql
import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

DORIS_FE_HTTP = "stackie1:8030"
DORIS_FE_MYSQL = "stackie1"
DORIS_USER = "root"
DORIS_PASS = "Stackie@DATN253"
TARGET_DB = "ufms"
TARGET_TABLE = "bench_sink_throughput"

DDL = f"""
DROP TABLE IF EXISTS {TARGET_DB}.{TARGET_TABLE};
CREATE TABLE {TARGET_DB}.{TARGET_TABLE} (
    run_id VARCHAR(50) NOT NULL,
    rank INT NOT NULL,
    window_end DATETIME NOT NULL,
    cell_id VARCHAR(20) NOT NULL,
    approx_cnt BIGINT NOT NULL,
    emit_t DATETIME NOT NULL,
    sink_t DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) DUPLICATE KEY (run_id, rank)
  DISTRIBUTED BY HASH(run_id) BUCKETS 12
  PROPERTIES ("replication_allocation" = "tag.location.default: 2");
"""


def setup_table():
    conn = pymysql.connect(host=DORIS_FE_MYSQL, port=9030,
                           user=DORIS_USER, password=DORIS_PASS)
    cur = conn.cursor()
    for stmt in DDL.strip().split(";"):
        s = stmt.strip()
        if s:
            cur.execute(s)
    conn.commit()
    conn.close()


def generate_batch(run_id: str, n: int, start_rank: int = 0) -> str:
    """Build CSV string of n rows."""
    lines = []
    now = time.strftime("%Y-%m-%d %H:%M:%S")
    for i in range(n):
        rank = start_rank + i
        cell = f"cell_{random.randint(0, 5000):05d}"
        cnt = random.randint(1, 10000)
        lines.append(f"{run_id},{rank},{now},{cell},{cnt},{now}")
    return "\n".join(lines)


def stream_load_one(batch_csv: str, label: str) -> tuple[float, bool, str]:
    """Stream Load one batch (handles FE→BE 307 redirect with re-attached auth)."""
    url = f"http://{DORIS_FE_HTTP}/api/{TARGET_DB}/{TARGET_TABLE}/_stream_load"
    headers = {
        "Expect": "100-continue",
        "label": label,
        "column_separator": ",",
        "columns": "run_id,rank,window_end,cell_id,approx_cnt,emit_t",
        "format": "csv",
        "timeout": "60",
    }
    auth = (DORIS_USER, DORIS_PASS)
    data = batch_csv.encode("utf-8")
    t0 = time.time()
    try:
        r1 = requests.put(url, headers=headers, data=data, auth=auth,
                          allow_redirects=False, timeout=60)
        if r1.status_code in (301, 302, 307, 308):
            be_url = r1.headers.get("Location", url)
            resp = requests.put(be_url, headers=headers, data=data, auth=auth,
                                allow_redirects=False, timeout=60)
        else:
            resp = r1
        dt = (time.time() - t0) * 1000.0
        if resp.status_code != 200:
            return (dt, False, f"HTTP {resp.status_code}")
        body = resp.json()
        if body.get("Status") not in ("Success", "Publish Timeout"):
            return (dt, False, body.get("Message", "non-Success"))
        return (dt, True, "")
    except Exception as e:
        return ((time.time() - t0) * 1000.0, False, str(e)[:100])


def loader_worker(run_id: str, worker_id: int, batches: int,
                  batch_rows: int) -> list[float]:
    """One loader: pushes `batches` batches sequentially."""
    latencies = []
    for b in range(batches):
        label = f"{run_id}_w{worker_id}_b{b}_{int(time.time()*1000)}"
        csv_data = generate_batch(run_id, batch_rows,
                                  start_rank=worker_id * 1_000_000 + b * batch_rows)
        dt_ms, ok, err = stream_load_one(csv_data, label)
        latencies.append(dt_ms)
        if not ok:
            print(f"[w{worker_id} b{b}] FAIL {err}", file=sys.stderr)
    return latencies


def pct(xs, p):
    if not xs:
        return float("nan")
    s = sorted(xs)
    k = max(0, min(len(s) - 1, int(round(len(s) * p / 100.0)) - 1))
    return s[k]


def run_bench(run_id: str, test_id: str, batch_rows: int,
              total_rows: int, concurrency: int) -> dict:
    setup_table()
    batches_per_worker = max(1, total_rows // (batch_rows * concurrency))
    total_planned = batches_per_worker * batch_rows * concurrency
    print(f"[{run_id}] {test_id} batch={batch_rows} rows={total_planned} "
          f"workers={concurrency} batches/worker={batches_per_worker}")

    t0 = time.time()
    all_latencies = []
    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        futs = [pool.submit(loader_worker, run_id, w,
                            batches_per_worker, batch_rows)
                for w in range(concurrency)]
        for f in as_completed(futs):
            all_latencies.extend(f.result())
    wall_s = time.time() - t0

    # verify rows in target table
    conn = pymysql.connect(host=DORIS_FE_MYSQL, port=9030,
                           user=DORIS_USER, password=DORIS_PASS,
                           database=TARGET_DB)
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {TARGET_TABLE} WHERE run_id = %s",
                (run_id,))
    rows_in_db = cur.fetchone()[0]
    conn.close()

    out = {
        "run_id":          run_id,
        "test_id":         test_id,
        "batch_rows":      batch_rows,
        "concurrency":     concurrency,
        "wall_s":          round(wall_s, 3),
        "rows_planned":    total_planned,
        "rows_in_db":      rows_in_db,
        "throughput_rps":  round(rows_in_db / wall_s, 1) if wall_s > 0 else 0,
        "n_loads":         len(all_latencies),
        "load_p50_ms":     round(pct(all_latencies, 50), 1),
        "load_p95_ms":     round(pct(all_latencies, 95), 1),
        "load_p99_ms":     round(pct(all_latencies, 99), 1),
        "load_max_ms":     round(max(all_latencies), 1) if all_latencies else 0,
        "error_count":     total_planned - rows_in_db,
    }
    return out


def main():
    ap = argparse.ArgumentParser(description="Doris Stream Load bench")
    ap.add_argument("--test", required=True,
                    choices=["D1-batch", "D2-conc"])
    ap.add_argument("--run-id", default=f"d_{int(time.time())}")
    ap.add_argument("--batch", type=int, default=5000,
                    help="Rows per Stream Load POST")
    ap.add_argument("--rows", type=int, default=200_000,
                    help="Total rows to load across all workers")
    ap.add_argument("--concurrency", type=int, default=1,
                    help="Parallel loader threads")
    args = ap.parse_args()

    random.seed(42)

    result = run_bench(args.run_id, args.test, args.batch,
                       args.rows, args.concurrency)
    result["ts_start"] = int(time.time() - result["wall_s"])
    result["ts_end"] = int(time.time())

    print(json.dumps(result, indent=2))

    # save CSV
    out_dir = Path(__file__).resolve().parent.parent / "results" / "doris"
    out_dir.mkdir(parents=True, exist_ok=True)
    out_csv = out_dir / f"{args.run_id}.csv"
    with open(out_csv, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(result.keys()))
        w.writeheader()
        w.writerow(result)
    print(f"Saved {out_csv}")


if __name__ == "__main__":
    main()
