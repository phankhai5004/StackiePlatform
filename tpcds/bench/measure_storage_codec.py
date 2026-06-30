#!/usr/bin/env python3
"""
Codec-controlled on-disk storage measurement for the TPC-DS rebench (Doris + Iceberg).

Doris: per-table `SHOW DATA` Size summed per db (authoritative single-replica metric;
the per-db Total row / data_length misbehave on uncompacted rowsets), polled until stable
across 3 reads so compaction + replica-sync transients have settled. Tables are repl=1
(gen_doris_schema.py) so the reported size is one on-disk copy.

Iceberg: boto3 sum of on-disk Parquet bytes under each namespace prefix on RustFS.

Runs locally (Doris MySQL port + RustFS S3 reachable from here).

  uv run python tpcds/bench/measure_storage_codec.py            # measure everything found
  uv run python tpcds/bench/measure_storage_codec.py --sf 1     # one scale factor
"""
import argparse
import re
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

OUT = Path(__file__).resolve().parent.parent / "results" / "tables" / "tpcds_storage_codec.csv"
BREAKDOWN = ["store_sales", "catalog_sales", "web_sales", "customer", "item"]
UNIT = {"B": 1, "KB": 2**10, "MB": 2**20, "GB": 2**30, "TB": 2**40}

# Doris dbs and Iceberg namespaces per (codec, sf). Iceberg namespace -> RustFS prefix.
DORIS_DB = lambda codec, sf: f"tpcds_{codec}_{sf}"
ICE_NS = lambda codec, sf: f"tpcds_{codec}_{sf}"
ICE_PREFIX = lambda codec, sf: f"lakehouse/iceberg/tpcds_{codec}_{sf}/"


def parse(s):
    m = re.match(r"\s*([\d.]+)\s*([KMGT]?B)\s*$", s or "", re.I)
    return float(m.group(1)) * UNIT[m.group(2).upper()] if m else 0.0


def _conn():
    import pymysql
    return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, autocommit=True, connect_timeout=10)


def doris_tables(cur, db):
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema=%s", (db,))
    return [r[0] for r in cur.fetchall()]


def doris_tbl_bytes(cur, db, t):
    cur.execute(f"SHOW DATA FROM `{db}`.`{t}`")
    for r in cur.fetchall():
        if str(r[0]).strip() == t:
            return parse(str(r[2]))
    return 0.0


def doris_measure(db, poll=12, interval=20):
    """Sum per-table SHOW DATA bytes; poll until 3 consecutive equal totals."""
    cur = _conn().cursor()
    tables = doris_tables(cur, db)
    if not tables:
        return None
    hist, per = [], {}
    for i in range(poll):
        per = {t: doris_tbl_bytes(cur, db, t) for t in tables}
        tot = sum(per.values())
        hist.append(round(tot, 0))
        print(f"  [{db}] read{i} total={tot/2**30:.4f} GiB", flush=True)
        if len(hist) >= 3 and hist[-1] == hist[-2] == hist[-3]:
            print(f"  [{db}] STABLE", flush=True)
            break
        time.sleep(interval)
    return per


def ice_measure(prefix):
    import boto3
    from botocore.client import Config
    s3 = boto3.client("s3", endpoint_url="http://stackie1:9000", aws_access_key_id="stackie",
                      aws_secret_access_key=DORIS_PASS,
                      config=Config(s3={"addressing_style": "path"}))
    data, meta = 0.0, 0.0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="stackie", Prefix=prefix):
        for o in page.get("Contents", []):
            rel = o["Key"][len(prefix):]
            if rel.startswith("metadata/"):
                meta += o["Size"]
            else:
                data += o["Size"]
    return data, meta


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sf", type=int, default=0, help="0 = all of 1,10,20")
    ap.add_argument("--codecs", default="lz4,zstd")
    args = ap.parse_args()
    sfs = [args.sf] if args.sf else [1, 10, 20]
    codecs = args.codecs.split(",")

    rows = []
    for sf in sfs:
        for codec in codecs:
            # Doris
            db = DORIS_DB(codec, sf)
            per = doris_measure(db)
            if per is not None:
                tot = sum(per.values())
                bd = {t: per.get(t, 0.0) for t in BREAKDOWN}
                print(f"DORIS {codec} sf{sf}: {tot/2**30:.4f} GiB  "
                      + "  ".join(f"{t}={bd[t]/2**20:.1f}MB" for t in BREAKDOWN), flush=True)
                rows.append(("doris", codec, sf, tot, bd))
            # Iceberg
            data, meta = ice_measure(ICE_PREFIX(codec, sf))
            if data > 0:
                print(f"ICE   {codec} sf{sf}: {data/2**30:.4f} GiB data  {meta/2**20:.1f}MB meta",
                      flush=True)
                rows.append(("iceberg", codec, sf, data, {}))

    OUT.parent.mkdir(parents=True, exist_ok=True)
    with OUT.open("w") as fp:
        fp.write("engine,codec,sf,total_gib," + ",".join(f"{t}_mib" for t in BREAKDOWN) + "\n")
        for eng, codec, sf, tot, bd in rows:
            fp.write(f"{eng},{codec},{sf},{tot/2**30:.4f},"
                     + ",".join(f"{bd.get(t,0.0)/2**20:.2f}" for t in BREAKDOWN) + "\n")
    print(f"\n-> {OUT}", flush=True)


if __name__ == "__main__":
    main()
