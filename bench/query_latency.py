#!/usr/bin/env python3
"""
Query-latency harness -- Axis 2 of docs/platform_benchmark_plan.md.

Times a fixed serving query set on either architecture, with the same SQL, same
data, same node:

  Q1  latest-window point lookup  -- SELECT * WHERE window_end = MAX(window_end)
  Q2  range scan                  -- last 1h of windows, filtered + ordered
  Q3  heavy aggregate             -- aggregated: busiest cells (GROUP BY cell ORDER BY
                                     SUM(cnt)); raw: windowed per-vehicle harsh-accel (LAG)

Each query runs --warmup untimed passes then --reps timed passes (monotonic clock,
result fully materialised). One invocation is one --mode; run the harness with the
ingest job stopped for `cold` and with it live for `under-write`, then
load_platform_results.py computes delta_under_write = under-write - cold.

  # Doris serving view (Lambda) -- pymysql:
  uv run python bench/query_latency.py --sink doris --mode cold --reps 10 --out q.csv

  # Iceberg (lakehouse) -- run under spark-submit for the catalog:
  spark-submit --master spark://stackie1:7077 bench/query_latency.py \
      --sink iceberg --engine spark --mode cold --reps 10 --out q.csv
"""
import argparse
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

DORIS_TABLE = "platform_cells"   # the Lambda serving view (speed UNION batch)
ICEBERG_TABLE_SPARK = "iceberg.ufms.platform_cells"
ICEBERG_TABLE_FLINK = "iceberg.ufms.platform_cells_flink"


def queries(table: str, hour_interval: str):
    """Q1-Q3 for the aggregated cells table; hour_interval is the dialect's 1-hour literal."""
    return {
        "Q1": f"SELECT * FROM {table} "
              f"WHERE window_end = (SELECT MAX(window_end) FROM {table})",
        "Q2": f"SELECT window_end, cell_id, cnt FROM {table} "
              f"WHERE window_end >= (SELECT MAX(window_end) FROM {table}) - {hour_interval} "
              f"ORDER BY window_end, cnt DESC",
        "Q3": f"SELECT cell_id, SUM(cnt) AS total FROM {table} "
              f"GROUP BY cell_id ORDER BY total DESC LIMIT 100",
    }


def raw_queries(table: str, part_pred: str = "", cutoff: int = 0):
    """Q1-Q3 for the RAW telemetry table (vehicle, event_t epoch-s, speed, x, y). event_t
    arithmetic is numeric (epoch seconds), so the SQL is dialect-agnostic (doris + spark).

    part_pred: dialect-specific day-partition predicate (" AND event_dt >= ..." /
    " AND event_ts >= ...") with a LITERAL cutoff, appended to Q1/Q2 — scalar subqueries
    cannot prune partitions at plan time, so the backend resolves MAX(event_t)-3600 once
    (untimed) and both stores get static day-partition pruning (DDL-parity 2026-07-08).

    cutoff > 0 pins the event_t window itself to [cutoff, cutoff+3600] as literals. The
    under-write protocol REQUIRES this: with PRODUCER_REALTIME ingest, a floating
    MAX(event_t)-3600 window swallows every live row, so cold and under-write passes
    would return wildly different result sets (the 2026-07-08 re-run first measured a
    +35 s doris "penalty" that was result-set growth + client fetch, not interference;
    the 2026-07-03 doris "no penalty" was a crashed sink). Both passes must be invoked
    with the SAME --cutoff so the timed work is identical and only the concurrent write
    load differs."""
    if cutoff > 0:
        ev_pred = f"event_t >= {cutoff} AND event_t < {cutoff + 3600}"
    else:
        ev_pred = f"event_t >= (SELECT MAX(event_t) FROM {table}) - 3600"
    return {
        # Q1 point lookup: one vehicle's recent track (serving hot path).
        "Q1": f"SELECT * FROM {table} WHERE vehicle = (SELECT vehicle FROM {table} LIMIT 1) "
              f"AND {ev_pred}{part_pred}",
        # Q2 range scan: last hour of events, ordered.
        "Q2": f"SELECT vehicle, event_t, speed FROM {table} "
              f"WHERE {ev_pred}{part_pred} ORDER BY event_t",
        # Q3 heavy aggregate (windowed): per-vehicle harsh-acceleration count. LAG over
        # each vehicle's ordered track (full partition + sort, not a hash aggregate), then
        # count consecutive-sample speed jumps -- a genuine analytic-window decision query.
        "Q3": f"SELECT vehicle, COUNT(*) AS n_harsh FROM ("
              f"SELECT vehicle, speed - LAG(speed) OVER "
              f"(PARTITION BY vehicle ORDER BY event_t) AS dv FROM {table}"
              f") w WHERE dv > 20 GROUP BY vehicle ORDER BY n_harsh DESC LIMIT 100",
    }


# ── backends: each returns (run_query(sql)->None, close()) ──────────────────────

def doris_backend(table: str, raw: bool = False, cutoff: int = 0):
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8,
                           read_timeout=600)
    # cold measurement: Doris's SQL result cache would serve repeated identical queries
    # from cache (reps 2..N ~ms), which is unfair against Spark/Iceberg (no such cache)
    # and hides the true compute cost of a heavy query. Turn it off so every rep recomputes.
    with conn.cursor() as _c:
        _c.execute("SET enable_sql_cache = false")

    def run(sql):
        with conn.cursor() as c:
            c.execute(sql)
            c.fetchall()          # force full materialisation
    if raw:
        if cutoff <= 0:
            with conn.cursor() as c:  # untimed: literal cutoff for partition pruning
                c.execute(f"SELECT MAX(event_t) - 3600 FROM {table}")
                v = c.fetchone()[0]
                cutoff = int(v) if v is not None else 0
        pred = f" AND event_dt >= FROM_UNIXTIME({cutoff})" if cutoff else ""
        qs = raw_queries(table, pred, cutoff)
    else:
        qs = queries(table, "INTERVAL 1 HOUR")
    return run, conn.close, qs


def iceberg_backend(engine: str, table_override: str = "", raw: bool = False, cutoff: int = 0):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("query_latency")
             .config("spark.pyspark.driver.python", sys.executable)
             .config("spark.pyspark.python", sys.executable)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if table_override:
        table = table_override if "." in table_override else f"iceberg.ufms.{table_override}"
    else:
        table = ICEBERG_TABLE_FLINK if engine == "flink" else ICEBERG_TABLE_SPARK

    def run(sql):
        spark.sql(sql).collect()  # force execution
    if raw:
        if cutoff <= 0:
            row = spark.sql(f"SELECT MAX(event_t) - 3600 FROM {table}").collect()[0][0]
            cutoff = int(row) if row is not None else 0
        pred = f" AND event_ts >= timestamp_seconds({cutoff})" if cutoff else ""
        qs = raw_queries(table, pred, cutoff)
    else:
        qs = queries(table, "INTERVAL '1' HOUR")
    return run, spark.stop, qs


def pct(vals, p):
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(p / 100.0 * len(vals)))]


def main():
    ap = argparse.ArgumentParser(description="serving query-latency harness (Q1-Q3)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=None, help="override table id")
    ap.add_argument("--raw", action="store_true",
                    help="use the RAW telemetry query set (vehicle-track / range / per-vehicle agg)")
    ap.add_argument("--cutoff", type=int, default=0,
                    help="raw mode: pin the query window to [cutoff, cutoff+3600] epoch-s "
                         "literals. REQUIRED for under-write runs (pass the same value to "
                         "the cold pass) so both passes time identical work")
    ap.add_argument("--mode", default="cold", choices=["cold", "warm", "under-write"])
    ap.add_argument("--reps", type=int, default=10)
    ap.add_argument("--warmup", type=int, default=0,
                    help="untimed passes before timing (use >0 for --mode warm)")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    if args.sink == "doris":
        run, close, qs = doris_backend(args.table or DORIS_TABLE, args.raw, args.cutoff)
    else:
        run, close, qs = iceberg_backend(args.engine, args.table or "", args.raw, args.cutoff)

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    results = {}
    try:
        for qid, sql in qs.items():
            for _ in range(args.warmup):
                try:
                    run(sql)
                except Exception as e:
                    print(f"[query] {qid} warmup error: {str(e)[:120]}", file=sys.stderr)
            lat = []
            for _ in range(args.reps):
                t = time.monotonic()
                try:
                    run(sql)
                except Exception as e:
                    print(f"[query] {qid} error: {str(e)[:160]}", file=sys.stderr)
                    continue
                lat.append((time.monotonic() - t) * 1000.0)
            results[qid] = lat
            if lat:
                print(f"[query] {args.sink}/{args.engine} {args.mode} {qid}: "
                      f"p50={pct(lat,50):.1f}ms p95={pct(lat,95):.1f}ms "
                      f"mean={sum(lat)/len(lat):.1f}ms n={len(lat)}")
    finally:
        try:
            close()
        except Exception:
            pass

    with out.open("w") as fp:
        fp.write("query_id,mode,n,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms\n")
        for qid, lat in results.items():
            if lat:
                fp.write(f"{qid},{args.mode},{len(lat)},{pct(lat,50):.1f},"
                         f"{pct(lat,95):.1f},{pct(lat,99):.1f},{sum(lat)/len(lat):.1f}\n")
            else:
                fp.write(f"{qid},{args.mode},0,NA,NA,NA,NA\n")
    print(f"[query] wrote {out}")


if __name__ == "__main__":
    main()
