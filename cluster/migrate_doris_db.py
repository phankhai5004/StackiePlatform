#!/usr/bin/env python3
"""Copy a whole Doris database between two clusters over the MySQL + Stream Load
protocols.

Written for the stackie -> bd move of `bus_ops` (the database behind every saved
Metabase question). There is no route from bd back to stackie, so this runs on the
workstation, the one host that reaches both FEs: stackie over its public IP, bd
over the OpenVPN tunnel.

Schema is replayed verbatim from SHOW CREATE TABLE. Rows move through HTTP Stream
Load in batches, never per-row INSERT (repo convention). Views are created last,
after the base tables they read exist.

    SRC_HOST=103.75.183.3 DST_HOST=10.1.11.6 DB=bus_ops \
        python cluster/migrate_doris_db.py all

    ... migrate_doris_db.py schema|data|views|verify [table ...]

`verify` compares exact COUNT(*) on both sides for every table and view; Doris'
information_schema.TABLE_ROWS is an estimate and will disagree, so trust `verify`.
"""
import json
import os
import random
import sys
import time

import pymysql
import requests

SRC_HOST = os.environ.get("SRC_HOST", "103.75.183.3")
DST_HOST = os.environ.get("DST_HOST", "10.1.11.6")
DB = os.environ.get("DB", "bus_ops")
USER = os.environ.get("DORIS_USER", "root")
PASS = os.environ.get("DORIS_PASS", "Stackie@DATN253")
QUERY_PORT = int(os.environ.get("DORIS_FE_QUERY_PORT", 9030))
HTTP_PORT = int(os.environ.get("DORIS_FE_HTTP_PORT", 8030))
BATCH = int(os.environ.get("BATCH", 50_000))


def connect(host, db=None):
    return pymysql.connect(host=host, port=QUERY_PORT, user=USER, password=PASS,
                           database=db, charset="utf8mb4")


def read_meta():
    """Table/view split plus every CREATE statement, straight from the source FE."""
    src = connect(SRC_HOST, DB)
    cur = src.cursor()
    cur.execute("show full tables")
    rows = cur.fetchall()
    tables = [r[0] for r in rows if r[1] == "BASE TABLE"]
    views = [r[0] for r in rows if r[1] != "BASE TABLE"]
    ddl = {}
    for t in tables + views:
        cur.execute(f"show create table `{t}`")
        ddl[t] = cur.fetchone()[1]
    src.close()
    return {"tables": tables, "views": views, "ddl": ddl}


def fix_view_ddl(sql):
    """SHOW CREATE VIEW emits the leading column list unquoted, so a column named
    after a reserved word (`order` in bus_ops.star_stop_times) is rejected by
    Doris' own parser on replay. Backtick every name in that list."""
    import re

    def quote(m):
        names = [n.strip() for n in m.group(1).split(",")]
        return "(" + ",".join(n if n.startswith("`") else f"`{n}`" for n in names) + ")"

    return re.sub(r"\(([^()]*)\)\s*\n?\s*AS ", lambda m: quote(m) + "\n AS ", sql, count=1)


def stream_load(table, rows):
    """Stream Load one JSON-lines batch. The FE answers 307 to a BE and requests
    drops auth across redirects, so re-send it by hand (same as common.stream_load)."""
    if not rows:
        return True
    label = f"migrate_{table}_{int(time.time())}_{random.randint(0, 99999):05d}"
    payload = "\n".join(json.dumps(r, default=str) for r in rows).encode("utf-8")
    url = f"http://{DST_HOST}:{HTTP_PORT}/api/{DB}/{table}/_stream_load"
    headers = {"label": label, "format": "json", "read_json_by_line": "true",
               "Expect": "100-continue", "timeout": "600", "max_filter_ratio": "0"}
    r = requests.put(url, data=payload, headers=headers, auth=(USER, PASS),
                     allow_redirects=False, timeout=300)
    if r.status_code in (301, 302, 307, 308):
        r = requests.put(r.headers["Location"], data=payload, headers=headers,
                         auth=(USER, PASS), allow_redirects=False, timeout=300)
    res = r.json()
    if res.get("Status") not in ("Success", "Publish Timeout"):
        print(f"  !! {table}: {res.get('Status')} {res.get('Message')} "
              f"{res.get('ErrorURL', '')}")
        return False
    return True


def do_schema(meta):
    dst = connect(DST_HOST)
    cur = dst.cursor()
    cur.execute(f"CREATE DATABASE IF NOT EXISTS {DB}")
    cur.execute(f"USE {DB}")
    for t in meta["tables"]:
        cur.execute(f"DROP TABLE IF EXISTS `{t}`")
        cur.execute(meta["ddl"][t])
        print(f"  table {t}")
    dst.close()


def do_views(meta):
    dst = connect(DST_HOST, DB)
    cur = dst.cursor()
    for v in meta["views"]:
        cur.execute(f"DROP VIEW IF EXISTS `{v}`")
        cur.execute(fix_view_ddl(meta["ddl"][v]))
        print(f"  view {v}")
    dst.close()


def do_data(meta, only=None):
    src = connect(SRC_HOST, DB)
    total = 0
    for t in meta["tables"]:
        if only and t not in only:
            continue
        cur = src.cursor(pymysql.cursors.SSDictCursor)   # server-side: no full buffering
        cur.execute(f"SELECT * FROM `{t}`")
        n = 0
        while True:
            chunk = cur.fetchmany(BATCH)
            if not chunk:
                break
            if not stream_load(t, chunk):
                sys.exit(f"FAILED loading {t}")
            n += len(chunk)
        cur.close()
        total += n
        print(f"  {t}: {n} rows")
    src.close()
    print(f"total rows copied: {total}")


def do_verify(meta):
    src, dst = connect(SRC_HOST, DB), connect(DST_HOST, DB)
    sc, dc = src.cursor(), dst.cursor()
    bad = 0
    for t in meta["tables"] + meta["views"]:
        sc.execute(f"select count(*) from `{t}`")
        dc.execute(f"select count(*) from `{t}`")
        a, b = sc.fetchone()[0], dc.fetchone()[0]
        if a != b:
            bad += 1
            print(f"  MISMATCH {t}: src={a} dst={b}")
    print(f"checked {len(meta['tables'])} tables + {len(meta['views'])} views: "
          f"{'ALL MATCH' if not bad else f'{bad} MISMATCHES'}")
    src.close()
    dst.close()
    return bad == 0


def main():
    what = sys.argv[1] if len(sys.argv) > 1 else "all"
    only = sys.argv[2:] or None
    print(f"{SRC_HOST} -> {DST_HOST}  db={DB}")
    meta = read_meta()
    if what in ("schema", "all"):
        print("== schema =="); do_schema(meta)
    if what in ("data", "all"):
        print("== data =="); do_data(meta, only)
    if what in ("views", "all"):
        print("== views =="); do_views(meta)
    if what in ("verify", "all"):
        print("== verify =="); sys.exit(0 if do_verify(meta) else 1)


if __name__ == "__main__":
    main()
