#!/usr/bin/env python3
"""
Authoritative Iceberg storage footprint via the table's own metadata tables (Spark).

Replaces the boto3 prefix-summing in bench/storage_footprint.py for the iceberg leg:
that approach is unreliable against the Gravitino REST catalog + RustFS (it cannot see
the table's metadata/ for some tables and counts stale orphan data files left by prior
snapshots). Iceberg's metadata tables are location- and catalog-agnostic ground truth:

  <t>.files          active data files of the current snapshot  (size, count)
  <t>.snapshots      snapshot (commit) count
  <t>.all_manifests  every manifest on disk + its byte length

Table-format metadata bytes = sum(all_manifests.length) plus the manifest-lists and
*.metadata.json, which Iceberg does not expose as a table; those are summed best-effort
via boto3 over the table's real metadata/ prefix (from DESCRIBE FORMATTED Location).
We never report less metadata than the manifests Iceberg knows about.

Run via spark-submit so the Gravitino catalog + extensions are in effect. Emits the same
CSV schema as storage_footprint.py so bench/run_platform.sh consumes it identically:

  spark-submit --master spark://stackie1:7077 bench/iceberg_footprint.py \
      --engine spark --codec zstd --out fp.csv
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

RAW_BYTES_PER_ROW = 300                      # ~300 B/event JSON (plan Dataset section)
CATALOG = "iceberg"
NAMESPACE = "ufms"
S3_ENDPOINT = "http://stackie1:9000"
S3_BUCKET = "stackie"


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


def _scalar(spark, sql, col, default=0):
    try:
        v = spark.sql(sql).collect()[0][col]
        return v if v is not None else default
    except Exception:
        return default


def _metadata_dir_bytes(location: str) -> float:
    """best-effort sum of <location>/metadata/ objects (manifest-lists + metadata.json)
    over RustFS; returns 0.0 if the listing is empty/unavailable."""
    try:
        import boto3
        from botocore.client import Config
        from stackie.common import DORIS_PASS
        # s3://bucket/key... -> (bucket, key)
        rest = location.split("://", 1)[1]
        bucket, key = rest.split("/", 1)
        prefix = key.rstrip("/") + "/metadata/"
        s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="stackie",
                          aws_secret_access_key=DORIS_PASS,
                          config=Config(s3={"addressing_style": "path"}))
        total = 0.0
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
            for o in page.get("Contents", []):
                total += o["Size"]
        return total
    except Exception:
        return 0.0


def measure(spark, engine: str):
    sfx = "_flink" if engine == "flink" else "_spark"
    t = f"{CATALOG}.{NAMESPACE}.platform_cells{sfx}"
    rows = spark.table(t).count()
    data_bytes = _scalar(spark, f"SELECT coalesce(sum(file_size_in_bytes),0) b FROM {t}.files", "b")
    snapshots = _scalar(spark, f"SELECT count(*) c FROM {t}.snapshots", "c")
    manifest_bytes = _scalar(spark, f"SELECT coalesce(sum(length),0) b FROM {t}.all_manifests", "b")
    # table's real metadata/ prefix comes from its Location (REST catalog assigns it)
    try:
        loc_rows = spark.sql(f"DESCRIBE FORMATTED {t}").where("col_name = 'Location'").collect()
        location = loc_rows[0]["data_type"] if loc_rows else ""
    except Exception:
        location = ""
    meta_dir_bytes = _metadata_dir_bytes(location) if location else 0.0
    # never report less metadata than Iceberg's own manifests; if boto3 saw the metadata/
    # dir it already includes those manifests, so take the larger of the two
    meta_bytes = max(meta_dir_bytes, float(manifest_bytes))
    return rows, float(data_bytes), float(meta_bytes), int(snapshots)


def main():
    ap = argparse.ArgumentParser(description="iceberg footprint via metadata tables")
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--codec", default="zstd")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    spark = build_spark(f"iceberg_footprint_{args.engine}")
    spark.sparkContext.setLogLevel("ERROR")
    rows, data_bytes, meta_bytes, snapshots = measure(spark, args.engine)
    spark.stop()

    footprint_gib = data_bytes / 2**30
    bytes_per_row = (data_bytes / rows) if rows else 0.0
    raw_bytes = RAW_BYTES_PER_ROW * rows
    compression_ratio = (raw_bytes / data_bytes) if data_bytes else 0.0
    meta_overhead_pct = (100.0 * meta_bytes / data_bytes) if data_bytes else 0.0

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w") as fp:
        fp.write("sink,engine,codec,rows_ingested,footprint_gib,compression_ratio,"
                 "bytes_per_row,meta_overhead_pct,snapshots,data_bytes,meta_bytes\n")
        fp.write(f"iceberg,{args.engine},{args.codec},{rows},{footprint_gib:.6f},"
                 f"{compression_ratio:.2f},{bytes_per_row:.1f},{meta_overhead_pct:.2f},"
                 f"{snapshots},{int(data_bytes)},{int(meta_bytes)}\n")
    print(f"[ice-footprint] iceberg/{args.engine} rows={rows} "
          f"data={footprint_gib*1024:.3f}MiB ratio={compression_ratio:.1f}x "
          f"bytes/row={bytes_per_row:.0f} meta={meta_overhead_pct:.1f}% "
          f"snapshots={snapshots} -> {out}")


if __name__ == "__main__":
    main()
