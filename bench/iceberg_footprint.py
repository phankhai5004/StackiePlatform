#!/usr/bin/env python3
"""
Authoritative Iceberg storage footprint via the table's own metadata tables (Spark).

Replaces the boto3 prefix-summing in bench/storage_footprint.py for the iceberg leg:
that approach is unreliable against the Gravitino REST catalog + RustFS (it cannot see
the table's metadata/ for some tables and counts stale orphan data files left by prior
snapshots). Iceberg's metadata tables are location- and catalog-agnostic ground truth:

  <t>.files          active data files of the current snapshot  (size, count)
  <t>.snapshots      snapshot (commit) count + the manifest-list of each
  <t>.manifests      the manifests referenced by the *current* snapshot + byte length

Table-format metadata bytes = the *live* metadata tree only: sum(manifests.length) +
the current snapshot's manifest-list + the current *.metadata.json. All three paths come
from Iceberg's own metadata tables (.manifests, .snapshots.manifest_list,
.metadata_log_entries) and are sized with single head_object calls -- NO prefix listing.
We deliberately do NOT sum the whole metadata/ prefix: Iceberg keeps a fresh cumulative
metadata.json per commit, so it grows O(N^2) in commit count and dwarfs the data (the old
code reported 15351% overhead for the Spark micro-batch table); worse, on a bloated table
RustFS list_objects_v2 over that prefix times out. The maintained measurement (after
expire_snapshots) then shows the steady-state metadata footprint.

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
S3_BUCKET = "stackie-thesis"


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


def _s3():
    import boto3
    from botocore.client import Config
    from stackie.common import DORIS_PASS
    return boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="rustfsadmin",
                        aws_secret_access_key="1234abcd",
                        config=Config(s3={"addressing_style": "path"}))


def _obj_size(s3, uri: str) -> float:
    """byte length of a single s3://bucket/key object; 0.0 if missing/unreadable."""
    try:
        rest = uri.split("://", 1)[1]
        bucket, key = rest.split("/", 1)
        return float(s3.head_object(Bucket=bucket, Key=key)["ContentLength"])
    except Exception:
        return 0.0


def _current_metadata_json_bytes(spark, s3, t: str) -> float:
    """size of only the *current* metadata.json, resolved WITHOUT listing the metadata/
    prefix. Iceberg keeps a fresh cumulative metadata.json per commit; on a bloated table
    that prefix has thousands of objects and RustFS list_objects_v2 times out (>2 min).
    The `<t>.metadata_log_entries` metadata table gives the current metadata.json path
    directly (newest row's `file`), so a single head_object sizes it -- no listing."""
    try:
        rows = spark.sql(f"SELECT file FROM {t}.metadata_log_entries "
                         f"ORDER BY timestamp DESC LIMIT 1").collect()
        uri = rows[0][0] if rows else ""
        return _obj_size(s3, uri) if uri else 0.0
    except Exception:
        return 0.0


def measure(spark, engine: str, table: str = ""):
    if table:
        t = table if "." in table else f"{CATALOG}.{NAMESPACE}.{table}"
    else:
        sfx = "_flink" if engine == "flink" else "_spark"
        t = f"{CATALOG}.{NAMESPACE}.platform_cells{sfx}"
    rows = spark.table(t).count()
    data_bytes = _scalar(spark, f"SELECT coalesce(sum(file_size_in_bytes),0) b FROM {t}.files", "b")
    snapshots = _scalar(spark, f"SELECT count(*) c FROM {t}.snapshots", "c")
    # Current metadata tree only (NOT the cumulative history): the manifests referenced by
    # the current snapshot (.manifests, not .all_manifests) + that snapshot's manifest-list
    # + the newest metadata.json. This is the live on-disk metadata Iceberg actually needs
    # to read the table, independent of how many stale commits linger before maintenance.
    cur_manifest_bytes = _scalar(spark, f"SELECT coalesce(sum(length),0) b FROM {t}.manifests", "b")
    try:
        ml_rows = spark.sql(f"SELECT manifest_list FROM {t}.snapshots "
                            f"ORDER BY committed_at DESC LIMIT 1").collect()
        manifest_list_uri = ml_rows[0][0] if ml_rows else ""
    except Exception:
        manifest_list_uri = ""
    s3 = _s3()
    ml_bytes = _obj_size(s3, manifest_list_uri) if manifest_list_uri else 0.0
    metajson_bytes = _current_metadata_json_bytes(spark, s3, t)
    meta_bytes = float(cur_manifest_bytes) + ml_bytes + metajson_bytes
    return rows, float(data_bytes), float(meta_bytes), int(snapshots)


def main():
    ap = argparse.ArgumentParser(description="iceberg footprint via metadata tables")
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--codec", default="zstd")
    ap.add_argument("--table", default="",
                    help="override table name (bare name -> iceberg.ufms.<name>); "
                         "default is platform_cells_{spark,flink} by --engine")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    spark = build_spark(f"iceberg_footprint_{args.engine}")
    spark.sparkContext.setLogLevel("ERROR")
    rows, data_bytes, meta_bytes, snapshots = measure(spark, args.engine, args.table)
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
