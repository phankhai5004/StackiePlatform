#!/usr/bin/env python3
"""
Iceberg table maintenance for the storage-footprint axis (raw vs maintained).

The streaming sinks commit once per micro-batch (Spark) / per checkpoint (Flink), so a
just-ingested Iceberg table is fragmented: many tiny data files and one snapshot +
manifest-list + cumulative metadata.json per commit. A production lakehouse runs
scheduled maintenance; this script applies the standard three procedures equally to
both engines' tables so bench/run_platform.sh can measure the footprint before
(raw) and after (maintained):

  1. rewrite_data_files  -- compact the many tiny per-batch Parquet files
  2. rewrite_manifests   -- merge the per-commit manifests
  3. expire_snapshots    -- drop superseded snapshots + their metadata (retain_last=1)

Run via spark-submit so the Gravitino Iceberg REST catalog + extensions from
/opt/spark/conf/spark-defaults.conf are in effect:

  spark-submit --master spark://stackie1:7077 bench/iceberg_maintain.py --engine spark
  -> prints  SNAPS_BEFORE=<n> SNAPS_AFTER=<n>  (parsed by the harness)

Spark and Flink write separate per-engine tables (platform_cells_spark / platform_cells_flink)
so their column types do not collide; pass --engine to pick the right one.
"""
import argparse
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

CATALOG = "iceberg"                      # Gravitino Iceberg REST catalog (spark-defaults)
NAMESPACE = "ufms"


def build_spark(app):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.pyspark.python", sys.executable)
            .getOrCreate())


def snap_count(spark, fq_table: str) -> int:
    try:
        return spark.table(f"{fq_table}.snapshots").count()
    except Exception:
        return -1


def main():
    ap = argparse.ArgumentParser(description="compact + expire an Iceberg platform table")
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default="",
                    help="override table (bare name -> ufms.<name>)")
    ap.add_argument("--retain-last", type=int, default=1,
                    help="snapshots to keep after expire_snapshots")
    args = ap.parse_args()

    if args.table:
        tbl = args.table.split(".")[-1]
    else:
        sfx = "_flink" if args.engine == "flink" else "_spark"
        tbl = f"platform_cells{sfx}"
    db_tbl = f"{NAMESPACE}.{tbl}"                 # arg form inside CALL <catalog>.system.*
    fq = f"{CATALOG}.{db_tbl}"                    # fully-qualified for spark.table()

    spark = build_spark(f"iceberg_maintain_{args.engine}")
    spark.sparkContext.setLogLevel("ERROR")

    before = snap_count(spark, fq)
    try:
        # compact small files (default target ~512 MiB; min-input-files=2 forces a rewrite
        # even when each file is already "large enough" by size but there are many of them)
        spark.sql(f"CALL {CATALOG}.system.rewrite_data_files("
                  f"table => '{db_tbl}', options => map('min-input-files','2'))")
        # merge the per-commit manifests into fewer manifest files
        spark.sql(f"CALL {CATALOG}.system.rewrite_manifests('{db_tbl}')")
        # drop superseded snapshots (and their now-unreferenced metadata) keeping retain_last.
        # older_than must be a TIMESTAMP literal (a function call like current_timestamp() is a
        # parse error inside CALL); use a moment just ahead of now so today's just-created
        # snapshots from the rewrites above are eligible for expiry.
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        spark.sql(f"CALL {CATALOG}.system.expire_snapshots("
                  f"table => '{db_tbl}', older_than => TIMESTAMP '{now}', "
                  f"retain_last => {args.retain_last})")
    except Exception as e:
        print(f"MAINTAIN_ERROR={str(e)[:300]}")
        spark.stop()
        sys.exit(2)

    after = snap_count(spark, fq)
    print(f"SNAPS_BEFORE={before} SNAPS_AFTER={after}")
    spark.stop()


if __name__ == "__main__":
    main()
