#!/usr/bin/env python3
"""
Schema-evolution micro-benchmark -- Axis 4b of docs/platform_benchmark_plan.md.

While the ingest job is live (orchestrate externally), add a nullable column to the
sink table and measure how disruptive it is:

  schema_change_ms      wall-clock to apply ALTER ... ADD COLUMN
  reader_downtime_s     time during which Q1 (latest-window lookup) errors / blocks,
                        measured by a probe thread polling Q1 across the change
  old_snapshot_readable can prior data still be read after the change (bool)

This contrasts Doris's online light schema change (no data rewrite) with Iceberg's
metadata-only evolution (new schema id; old Parquet untouched, time-travel intact).

  # Doris:
  uv run python bench/schema_evolution.py --sink doris --out se.csv

  # Iceberg -- run under spark-submit for the catalog:
  spark-submit --master spark://stackie1:7077 bench/schema_evolution.py \
      --sink iceberg --engine spark --out se.csv
"""
import argparse
import sys
import threading
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

DORIS_TABLE = "platform_cells_speed"
ICEBERG_TABLE_SPARK = "iceberg.ufms.platform_cells"
ICEBERG_TABLE_FLINK = "iceberg.ufms.platform_cells_flink"
NEW_COL = "bench_evo"


# ── probe thread: poll Q1 (latest-window lookup) and log success/failure ────────

class ReaderProbe(threading.Thread):
    def __init__(self, run_q1, period=0.05):
        super().__init__(daemon=True)
        self.run_q1, self.period = run_q1, period
        self.stop = threading.Event()
        self.samples = []     # (t, ok)

    def run(self):
        while not self.stop.is_set():
            t = time.time()
            ok = True
            try:
                self.run_q1()
            except Exception:
                ok = False
            self.samples.append((t, ok))
            slp = self.period - (time.time() - t)
            if slp > 0:
                time.sleep(slp)

    def downtime_s(self) -> float:
        """Longest contiguous run of failed probes (the reader-blocked window)."""
        worst = cur = 0.0
        run_start = None
        for i, (t, ok) in enumerate(self.samples):
            if not ok:
                if run_start is None:
                    run_start = t
                cur = t - run_start
                worst = max(worst, cur)
            else:
                run_start = None
                cur = 0.0
        return round(worst, 3)


# ── Doris backend ───────────────────────────────────────────────────────────────

def _q1_sql(table: str, raw: bool) -> str:
    """Reader-probe query: the serving hot path. Aggregated tables have window_end;
    raw pass-through tables don't, so probe the vehicle-track lookup instead (same
    query as query_latency.py's raw Q1) -- probing window_end on a raw table just
    measures a permanent error, not reader downtime."""
    if raw:
        return (f"SELECT * FROM {table} WHERE vehicle = "
                f"(SELECT vehicle FROM {table} LIMIT 1) "
                f"ORDER BY event_t DESC LIMIT 100")
    return (f"SELECT * FROM {table} WHERE window_end = "
            f"(SELECT MAX(window_end) FROM {table})")


def doris_backend(table: str, raw: bool = False):
    import pymysql

    def conn():
        return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                               password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)
    probe_conn = conn()
    full = f"{DORIS_DB}.{table}"
    q1 = _q1_sql(full, raw)

    def run_q1():
        with probe_conn.cursor() as c:
            c.execute(q1)
            c.fetchall()

    def drop_col():
        try:
            c2 = conn()
            with c2.cursor() as c:
                c.execute(f"ALTER TABLE {full} DROP COLUMN {NEW_COL}")
            c2.close()
        except Exception:
            pass

    def add_col():
        c2 = conn()
        with c2.cursor() as c:
            # plain nullable INT, no DEFAULT -- matches the iceberg ALTER exactly
            # (DDL-parity 2026-07-08); a DEFAULT is extra work iceberg is not asked to do
            c.execute(f"ALTER TABLE {full} ADD COLUMN {NEW_COL} INT")
        c2.close()

    def old_readable():
        try:
            run_q1()
            return True
        except Exception:
            return False

    return run_q1, add_col, drop_col, old_readable, probe_conn.close


# ── Iceberg backend (Spark SQL) ─────────────────────────────────────────────────

def iceberg_backend(engine: str, table_override: str = "", raw: bool = False):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    spark = (SparkSession.builder.appName("schema_evolution")
             .config("spark.pyspark.driver.python", sys.executable)
             .config("spark.pyspark.python", sys.executable)
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    if table_override:
        table = table_override if "." in table_override else f"iceberg.ufms.{table_override}"
    else:
        table = ICEBERG_TABLE_FLINK if engine == "flink" else ICEBERG_TABLE_SPARK

    # snapshot id before the change -> verify time-travel still works after
    pre_sid = [None]
    try:
        snaps = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots "
                          f"ORDER BY committed_at DESC LIMIT 1").collect()
        pre_sid[0] = snaps[0]["snapshot_id"] if snaps else None
    except Exception:
        pass

    q1 = _q1_sql(table, raw)

    def run_q1():
        spark.sql(q1).collect()

    def drop_col():
        try:
            spark.sql(f"ALTER TABLE {table} DROP COLUMN {NEW_COL}")
        except Exception:
            pass

    def add_col():
        spark.sql(f"ALTER TABLE {table} ADD COLUMN {NEW_COL} INT")

    def old_readable():
        if pre_sid[0] is None:
            return True
        try:
            spark.sql(f"SELECT COUNT(*) FROM {table} VERSION AS OF {pre_sid[0]}").collect()
            return True
        except Exception:
            return False

    return run_q1, add_col, drop_col, old_readable, spark.stop


def main():
    ap = argparse.ArgumentParser(description="schema-evolution micro-benchmark")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=None, help="override table id")
    ap.add_argument("--raw", action="store_true",
                    help="probe with the raw vehicle-track query (no window_end col)")
    ap.add_argument("--settle-s", type=float, default=3.0,
                    help="probe time before and after the ALTER")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    if args.sink == "doris":
        run_q1, add_col, drop_col, old_readable, close = doris_backend(
            args.table or DORIS_TABLE, raw=args.raw)
    else:
        run_q1, add_col, drop_col, old_readable, close = iceberg_backend(
            args.engine, args.table or "", raw=args.raw)

    schema_change_ms = float("nan")
    try:
        drop_col()                       # ensure a clean slate (best effort)
        probe = ReaderProbe(run_q1)
        probe.start()
        time.sleep(args.settle_s)        # baseline reads before the change

        t = time.monotonic()
        add_col()
        schema_change_ms = (time.monotonic() - t) * 1000.0

        time.sleep(args.settle_s)        # reads during/after the change
        probe.stop.set()
        probe.join(timeout=5)

        downtime = probe.downtime_s()
        readable = old_readable()
        drop_col()                       # cleanup so the next run can re-add
    finally:
        try:
            close()
        except Exception:
            pass

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w") as fp:
        fp.write("sink,engine,schema_change_ms,reader_downtime_s,old_snapshot_readable\n")
        fp.write(f"{args.sink},{args.engine},{schema_change_ms:.1f},{downtime},"
                 f"{int(readable)}\n")
    print(f"[schema] {args.sink}/{args.engine} change={schema_change_ms:.1f}ms "
          f"reader_downtime={downtime}s old_readable={readable} -> {out}")


if __name__ == "__main__":
    main()
