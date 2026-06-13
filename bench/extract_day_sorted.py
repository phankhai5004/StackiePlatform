#!/usr/bin/env python3
"""Extract ONE event_date from Doris into time-SORTED CSV chunks for the live demo.

A single global ORDER BY over a busy day (2025-03-22 ~ 16M rows) blows the Doris
BE memory limit. Instead we page by datetime in fixed time buckets: each bucket
is sorted server-side (small, cheap) and buckets are processed in ascending
order, so the concatenation is globally chronological. `producer.py
--ordered-dir` then replays the day in real time order.

    uv run python bench/extract_day_sorted.py 2025-03-22
    uv run python bench/extract_day_sorted.py 2025-03-22 --bucket 1800 --chunk 200000
"""
import argparse
import csv
import json
from pathlib import Path
import pymysql

ROOT = Path(__file__).resolve().parent.parent
COLS = ["vehicle", "datetime", "driver", "speed", "x", "y", "heading",
        "ignition", "aircon", "door_up", "door_down"]

ap = argparse.ArgumentParser()
ap.add_argument("date", help="event_date, e.g. 2025-03-22")
ap.add_argument("--bucket", type=int, default=1800, help="sort window seconds (default 30 min)")
ap.add_argument("--chunk", type=int, default=200_000, help="rows per output CSV")
args = ap.parse_args()

out = ROOT / "data" / f"day_{args.date.replace('-', '')}"
out.mkdir(parents=True, exist_ok=True)
for p in out.glob("part-*.csv"):
    p.unlink()


def conn():
    return pymysql.connect(host="stackie1", port=9030, user="root",
                           password="Stackie@DATN253", database="stackie",
                           charset="utf8mb4", read_timeout=7200)


c = conn(); cur = c.cursor()
cur.execute(f"SELECT MIN(datetime), MAX(datetime), COUNT(*) FROM gps_raw WHERE event_date='{args.date}'")
tmin, tmax, total = cur.fetchone()
c.close()
tmin, tmax, total = int(tmin), int(tmax), int(total)
print(f"[extract] {args.date}: {total:,} rows, datetime {tmin}..{tmax} "
      f"({(tmax - tmin) / 3600:.1f} h), bucket={args.bucket}s")

idx, n_in_chunk, written = 0, 0, 0
fh = open(out / f"part-{idx:05d}.csv", "w", newline=""); wr = csv.writer(fh); wr.writerow(COLS)
parts = []

a = tmin
while a <= tmax:
    b = a + args.bucket
    c = conn(); cur = c.cursor()
    cur.execute(f"SELECT {', '.join(COLS)} FROM gps_raw "
                f"WHERE event_date='{args.date}' AND datetime>={a} AND datetime<{b} "
                f"ORDER BY datetime")
    rows = cur.fetchall()
    c.close()
    for row in rows:
        if n_in_chunk >= args.chunk:
            fh.close(); parts.append({"file": f"part-{idx:05d}.csv", "rows": n_in_chunk})
            idx += 1; n_in_chunk = 0
            fh = open(out / f"part-{idx:05d}.csv", "w", newline=""); wr = csv.writer(fh); wr.writerow(COLS)
        wr.writerow(row); n_in_chunk += 1; written += 1
    a = b
    if written and rows:
        print(f"  t<{b}: {written:,}/{total:,} rows")

fh.close(); parts.append({"file": f"part-{idx:05d}.csv", "rows": n_in_chunk})
json.dump({"event_date": args.date, "total_rows": written, "sorted_by": "datetime",
           "bucket_s": args.bucket, "chunk_rows": args.chunk, "t0": tmin, "t1": tmax,
           "n_chunks": len(parts)}, open(out / "manifest.json", "w"), indent=2)
print(f"[extract] {written:,} rows -> {len(parts)} sorted chunks in {out}")
