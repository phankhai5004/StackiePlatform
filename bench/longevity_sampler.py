#!/usr/bin/env python3
"""
Longevity sampler -- the long-duration maintenance-debt study (raw shape).

Every --interval seconds it records, for the streaming raw sink under test, the
metrics that accumulate over hours of continuous commits (the lakehouse small-file /
snapshot debt, and Doris's rowset analog):

  doris   -> rows (SELECT COUNT), on-disk bytes (SHOW DATA), max tablet version count
             (rowset fragmentation), visibility age (now - MAX(emit_t) visible)
  iceberg -> rows / data-file count / data bytes / snapshot count straight from the
             current snapshot summary in the newest *.metadata.json (resolved via the
             Gravitino REST catalog, no listing, no Spark -- same trick as
             bench/platform_sampler.py), visibility age = now - snapshot timestamp

Outputs:
  <out>/timeseries.csv   t_unix,elapsed_s,rows,bytes,files_or_versions,snapshots,vis_age_s
  <out>/summary.csv      loader-compatible one-liner (write_rps, footprint_gib,
                         snapshots, rows_ingested)

  uv run python bench/longevity_sampler.py --sink iceberg --table long_raw_ice \
      --duration 5400 --interval 60 --out results/platform/rawlong_iceberg_spark_x
"""
import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

S3_ENDPOINT = "http://stackie1:9000"
ICEBERG_REST = "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables"


# ── doris probes ──────────────────────────────────────────────────────────────────

def _doris_conn():
    import pymysql
    return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)


def doris_sample(table: str):
    """(rows, bytes, max_versions, vis_age_s) -- -1 on error, carried forward by caller."""
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute(f"SELECT COUNT(*), UNIX_TIMESTAMP(NOW()) - UNIX_TIMESTAMP(MAX(emit_t)) "
                      f"FROM {DORIS_DB}.{table}")
            rows, age = c.fetchone()
            c.execute(f"SHOW DATA FROM {DORIS_DB}.{table}")
            size_bytes = 0
            for r in c.fetchall():
                if r[0] == table and r[2]:
                    size_bytes = _parse_size(r[2])
            c.execute(f"SHOW TABLETS FROM {DORIS_DB}.{table}")
            versions = [int(r[4]) for r in c.fetchall() if str(r[4]).isdigit()]
        db.close()
        return int(rows), size_bytes, (max(versions) if versions else -1), \
            (float(age) if age is not None else -1)
    except Exception as e:
        print(f"[longevity] doris sample error: {str(e)[:120]}", file=sys.stderr)
        return -1, -1, -1, -1


def _parse_size(s: str) -> int:
    s = s.strip()
    for unit, mul in (("TB", 1 << 40), ("GB", 1 << 30), ("MB", 1 << 20),
                      ("KB", 1 << 10), ("B", 1)):
        if s.endswith(unit):
            try:
                return int(float(s[: -len(unit)].strip()) * mul)
            except ValueError:
                return -1
    return -1


# ── iceberg probes (REST + metadata.json, no Spark) ───────────────────────────────

def _s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=S3_ENDPOINT, aws_access_key_id="rustfsadmin",
                        aws_secret_access_key="1234abcd",
                        config=Config(s3={"addressing_style": "path"}))


def iceberg_sample(table: str):
    """(rows, data_bytes, data_files, snapshots, vis_age_s) from the current snapshot
    summary; the metadata.json also carries the full snapshot list."""
    import requests
    try:
        j = requests.get(f"{ICEBERG_REST}/{table}",
                         headers={"Accept": "application/json"}, timeout=10).json()
        meta_loc = j.get("metadata-location") or j.get("metadata", {}).get("metadata-location")
        if not meta_loc:
            return 0, 0, 0, 0, -1
        rest = meta_loc.split("://", 1)[1]
        bucket, key = rest.split("/", 1)
        meta = json.loads(_s3_client().get_object(Bucket=bucket, Key=key)["Body"].read())
        snaps = meta.get("snapshots", [])
        if not snaps:
            return 0, 0, 0, 0, -1
        cur_id = meta.get("current-snapshot-id")
        cur = next((s for s in snaps if s.get("snapshot-id") == cur_id), snaps[-1])
        summ = cur.get("summary", {})
        vis_age = time.time() - cur.get("timestamp-ms", 0) / 1000.0
        return (int(summ.get("total-records", 0)),
                int(summ.get("total-files-size", 0)),
                int(summ.get("total-data-files", 0)),
                len(snaps), round(vis_age, 1))
    except Exception as e:
        print(f"[longevity] iceberg sample error: {str(e)[:120]}", file=sys.stderr)
        return -1, -1, -1, -1, -1


def main():
    ap = argparse.ArgumentParser(description="long-duration ingest sampler")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--table", required=True, help="bare table name")
    ap.add_argument("--duration", type=int, default=5400)
    ap.add_argument("--interval", type=int, default=60)
    ap.add_argument("--rate-rps", type=int, default=10000)
    ap.add_argument("--out", required=True, help="output DIRECTORY")
    args = ap.parse_args()

    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    ts_path = out / "timeseries.csv"
    t0 = time.time()
    rows0 = None
    last = {"rows": 0, "bytes": 0, "ff": 0, "snaps": 0, "age": -1}

    with ts_path.open("w") as fp:
        fp.write("t_unix,elapsed_s,rows,bytes,files_or_versions,snapshots,vis_age_s\n")
        while time.time() - t0 < args.duration:
            t = time.time()
            if args.sink == "doris":
                rows, nbytes, ff, age = doris_sample(args.table)
                snaps = 0
            else:
                rows, nbytes, ff, snaps, age = iceberg_sample(args.table)
            # carry the last good value forward over transient probe failures
            if rows >= 0:
                last = {"rows": rows, "bytes": nbytes, "ff": ff, "snaps": snaps, "age": age}
                if rows0 is None:
                    rows0, t_first = rows, t
            fp.write(f"{t:.0f},{t - t0:.0f},{last['rows']},{last['bytes']},"
                     f"{last['ff']},{last['snaps']},{last['age']}\n")
            fp.flush()
            slp = args.interval - (time.time() - t)
            if slp > 0:
                time.sleep(slp)

    write_rps = 0.0
    if rows0 is not None and time.time() > t_first:
        write_rps = (last["rows"] - rows0) / (time.time() - t_first)
    run_id = out.name
    with (out / "summary.csv").open("w") as fp:
        fp.write("run_id,arch,sink,engine,codec,rate_rps,slice,phase,write_rps,"
                 "rows_ingested,footprint_gib,snapshots\n")
        arch = "lambda" if args.sink == "doris" else "lakehouse"
        fp.write(f"{run_id},{arch},{args.sink},spark,zstd,{args.rate_rps},medium,"
                 f"longevity,{write_rps:.1f},{last['rows']},"
                 f"{last['bytes'] / (1 << 30):.4f},{last['snaps']}\n")
    print(f"[longevity] {args.sink}/{args.table}: rows={last['rows']} "
          f"write_rps={write_rps:.0f} bytes={last['bytes']} "
          f"files/versions={last['ff']} snapshots={last['snaps']} -> {out}")


if __name__ == "__main__":
    main()
