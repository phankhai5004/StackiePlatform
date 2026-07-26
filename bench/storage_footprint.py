#!/usr/bin/env python3
"""
Storage-footprint collector -- Axis 3 of docs/platform_benchmark_plan.md.

After a fixed-slice ingest, measure the on-disk size of the sink table per format
and codec:

  doris    -> SHOW DATA FROM ufms.<table>  (FE-reported size) + SELECT COUNT(*)
  iceberg  -> boto3 list_objects_v2 paginated Size sum on RustFS, split into
              data (Parquet under .../data/) vs metadata (Iceberg manifests /
              manifest-lists / *.metadata.json under .../metadata/); rows from the
              latest snapshot's total-records.

Metrics (one CSV row):
  footprint_gib       data bytes / 2^30
  compression_ratio   raw_json_bytes (~300 B * rows) / data bytes
  bytes_per_row       data bytes / rows
  meta_overhead_pct   metadata bytes / data bytes * 100   (iceberg only)

  uv run python bench/storage_footprint.py --sink doris  --codec zstd --out fp.csv
  uv run python bench/storage_footprint.py --sink iceberg --engine spark --codec zstd --out fp.csv

(The Doris SHOW DATA size is a single-replica data size; replication_num=2 is a
storage-isolation caveat to disclose, not double-counted here. boto3 sees raw
object sizes on the shared RustFS, which also backs Doris BE -- note the imperfect
isolation per the plan's Threats to Validity.)
"""
import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

RAW_BYTES_PER_ROW = 300         # ~300 B/event JSON (plan Dataset section)
S3_ENDPOINT = "http://stackie1:9000"
S3_BUCKET = "stackie-thesis"
S3_KEY, S3_SECRET = "rustfsadmin", "1234abcd"
ICEBERG_WAREHOUSE_PREFIX = "lakehouse/iceberg"
DORIS_TABLE = "platform_cells_speed"

_SIZE_UNITS = {"B": 1, "KB": 2**10, "MB": 2**20, "GB": 2**30, "TB": 2**40,
               "K": 2**10, "M": 2**20, "G": 2**30, "T": 2**40, "": 1}


def parse_size(s: str) -> float:
    """Doris SHOW DATA size string -> bytes ('24.100 GB', '512.000 MB', '0.000')."""
    m = re.match(r"\s*([\d.]+)\s*([KMGT]?B?)\s*$", s or "", re.I)
    if not m:
        return 0.0
    val, unit = float(m.group(1)), m.group(2).upper()
    return val * _SIZE_UNITS.get(unit, 1)


# ── Doris ───────────────────────────────────────────────────────────────────────

def doris_footprint(table: str):
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)
    data_bytes, rows = 0.0, 0
    with conn.cursor() as c:
        c.execute(f"SHOW DATA FROM {DORIS_DB}.{table}")
        # columns: TableName, IndexName, Size, ReplicaCount, RowCount, RemoteSize
        # the per-table row has TableName == table; the trailing 'Total' row has an
        # empty TableName (Total is in IndexName), so match on column 0.
        for row in c.fetchall():
            if str(row[0]).lower() == table.lower():
                data_bytes = parse_size(str(row[2]))
                break
        c.execute(f"SELECT COUNT(*) FROM {DORIS_DB}.{table}")
        rows = int(c.fetchone()[0])
    conn.close()
    return data_bytes, 0.0, rows, 0   # doris has no table-format metadata / snapshots


# ── Iceberg (boto3 on RustFS) ───────────────────────────────────────────────────

def _s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=S3_ENDPOINT,
                        aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET,
                        config=Config(s3={"addressing_style": "path"}))


def iceberg_footprint(engine: str):
    import json
    tbl = "platform_cells_flink" if engine == "flink" else "platform_cells_spark"
    base = f"{ICEBERG_WAREHOUSE_PREFIX}/ufms/{tbl}/"
    s3 = _s3_client()
    data_bytes, meta_bytes = 0.0, 0.0
    newest_meta, newest_t = None, None
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=base):
        for obj in page.get("Contents", []):
            key, size = obj["Key"], obj["Size"]
            rel = key[len(base):]
            if rel.startswith("metadata/"):
                meta_bytes += size
                if key.endswith(".metadata.json") and (
                        newest_t is None or obj["LastModified"] > newest_t):
                    newest_meta, newest_t = key, obj["LastModified"]
            else:                                  # data/ (and any other data files)
                data_bytes += size
    rows, n_snapshots = 0, 0
    if newest_meta:
        meta = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=newest_meta)["Body"].read())
        snaps = meta.get("snapshots", [])
        n_snapshots = len(snaps)
        if snaps:
            rows = int(snaps[-1].get("summary", {}).get("total-records", 0))
    return data_bytes, meta_bytes, rows, n_snapshots


def main():
    ap = argparse.ArgumentParser(description="storage footprint per (sink, codec)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=DORIS_TABLE, help="doris target table")
    ap.add_argument("--codec", default="zstd")
    ap.add_argument("--rows", type=int, default=0, help="override row count (else measured)")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    if args.sink == "doris":
        data_bytes, meta_bytes, rows, n_snapshots = doris_footprint(args.table)
    else:
        data_bytes, meta_bytes, rows, n_snapshots = iceberg_footprint(args.engine)
    if args.rows:
        rows = args.rows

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
        fp.write(f"{args.sink},{args.engine},{args.codec},{rows},{footprint_gib:.4f},"
                 f"{compression_ratio:.2f},{bytes_per_row:.1f},{meta_overhead_pct:.2f},"
                 f"{n_snapshots},{int(data_bytes)},{int(meta_bytes)}\n")
    print(f"[footprint] {args.sink}/{args.engine} codec={args.codec} rows={rows} "
          f"data={footprint_gib:.3f}GiB ratio={compression_ratio:.1f}x "
          f"bytes/row={bytes_per_row:.0f} meta={meta_overhead_pct:.1f}% "
          f"snapshots={n_snapshots} -> {out}")


if __name__ == "__main__":
    main()
