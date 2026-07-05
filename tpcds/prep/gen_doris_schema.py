#!/usr/bin/env python3
"""
Apply the TPC-DS Doris schema to a target DB with an EXPLICIT compression codec and
single replica -- the codec-controlled storage rebench (see
thesis_report/graphics/OLAP/eval_tpcds_storage and the codec-bug context: the FE config
`default_compression_type = ZSTD` means a table with no explicit `compression` property
silently lands as ZSTD, so the old "LZ4 vs ZSTD" figure was ZSTD vs ZSTD).

Reads tpcds/ddl/doris/schema.sql and rewrites, per target db:
  USE tpcds;                              -> USE <db>;
  PROPERTIES("replication_num"="2");      -> PROPERTIES("replication_num" = "1",
                                                        "compression" = "<codec>");
Keeps every table's real BUCKETS n so the lz4 and zstd dbs differ ONLY by codec
(clean controlled delta). repl=1 => SHOW DATA reports a single on-disk copy.

  uv run python tpcds/prep/gen_doris_schema.py --db tpcds_zstd_1 --codec zstd
  uv run python tpcds/prep/gen_doris_schema.py --db tpcds_lz4_1  --codec lz4

Runs locally (DDL over the Doris MySQL port). After applying it verifies that
SHOW CREATE TABLE <db>.store_sales echoes "compression" = "<codec>", and aborts loudly
if absent (that silent fallback is exactly the bug this fixes). Load data afterwards with
the spark-doris-connector loader:
  spark-submit tpcds/prep/load_doris.py --db <db>   (reads the .dat via Spark).
"""
import argparse
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

SCHEMA = Path(__file__).resolve().parent.parent / "ddl" / "doris" / "schema.sql"
VALID = {"lz4", "lz4hc", "zstd", "zlib", "snappy", "lz4f", "none"}


def rewrite(sql: str, db: str, codec: str) -> str:
    sql = re.sub(r"^\s*USE\s+\w+\s*;", f"USE {db};", sql, count=1, flags=re.I | re.M)
    sql = re.sub(
        r'PROPERTIES\s*\(\s*"replication_num"\s*=\s*"\d+"\s*\)',
        f'PROPERTIES("replication_num" = "1", "compression" = "{codec}")',
        sql, flags=re.I,
    )
    return sql


def main():
    ap = argparse.ArgumentParser(description="apply codec+repl1 TPC-DS Doris schema")
    ap.add_argument("--db", required=True)
    ap.add_argument("--codec", required=True, choices=sorted(VALID))
    args = ap.parse_args()

    import pymysql
    sql = rewrite(SCHEMA.read_text(), args.db, args.codec)
    # strip line/inline comments before splitting on ';' (a comment in schema.sql
    # contains a ';', which would otherwise corrupt statement splitting).
    sql = "\n".join(line.split("--", 1)[0] for line in sql.splitlines())
    stmts = [s.strip() for s in sql.split(";") if s.strip()]

    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, autocommit=True, connect_timeout=10)
    cur = conn.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {args.db}")
    cur.execute(f"USE {args.db}")
    n = 0
    for s in stmts:
        if s.upper().startswith("USE "):
            continue
        cur.execute(s)
        n += 1
    print(f"[schema] {args.db}: applied {n} statements, codec={args.codec}", flush=True)

    # Verify the codec actually persisted on the biggest fact table. Subtlety: Doris
    # normalizes away a `compression` property that EQUALS the FE default
    # (default_compression_type, = ZSTD on this cluster), so SHOW CREATE echoes nothing for
    # a zstd table -- an empty echo therefore means "= FE default". The effective codec is
    # the echoed value, else the FE default. This still catches the real bug (request lz4
    # but it silently falls back to the default zstd -> effective=zstd != lz4 -> FAIL).
    cur.execute(f"SHOW CREATE TABLE `{args.db}`.`store_sales`")
    ddl = cur.fetchone()[1]
    got = re.findall(r'"compression"\s*=\s*"([^"]*)"', ddl, re.I)
    cur.execute("ADMIN SHOW FRONTEND CONFIG LIKE 'default_compression_type'")
    fe_default = cur.fetchone()[1]
    conn.close()
    effective = got[0] if got else fe_default
    if effective.lower() != args.codec.lower():
        sys.exit(f"[schema] FAIL: {args.db}.store_sales effective codec={effective!r} "
                 f"(echo={got!r}, fe_default={fe_default!r}) != {args.codec!r}")
    print(f"[schema] VERIFIED {args.db}.store_sales effective codec={effective} "
          f"(echo={got or 'none=default'})", flush=True)


if __name__ == "__main__":
    main()
