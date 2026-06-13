#!/usr/bin/env python3
"""Extract the medium slice from Doris into time-SORTED CSV chunks.

The default `data/medium` export is partitioned by vehicle (12 files, one
thread each), so the producer blasts events out of time order and the live
windows mix time ranges. This writes `data/medium_sorted/part-NNNNN.csv`,
globally ordered by event `datetime` (epoch seconds, ascending), so a
single-threaded producer (`producer.py --ordered-dir`) replays events in
real chronological order -> consistent top-K over time.

Uses the SAME 50 vehicles as the existing `data/medium` slice (read from its
CSVs) so the row count matches (1,095,348).

    uv run python bench/extract_medium_sorted.py
"""
import json
from pathlib import Path
import pandas as pd
import pymysql

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "data" / "medium"
OUT = ROOT / "data" / "medium_sorted"
OUT.mkdir(parents=True, exist_ok=True)
CHUNK = 100_000
START, END = "2025-06-16", "2025-06-22"

# 1. reuse the canonical 50-vehicle set from the existing slice
veh = set()
for f in sorted(SRC.glob("part-*.csv")):
    veh |= set(pd.read_csv(f, usecols=["vehicle"])["vehicle"].astype(str).unique())
veh = sorted(veh)
print(f"[extract] {len(veh)} vehicles from {SRC}")

# 2. pull from Doris, globally ordered by event time
conn = pymysql.connect(host="stackie1", port=9030, user="root",
                       password="Stackie@DATN253", database="stackie", charset="utf8mb4")
ph = ",".join(["%s"] * len(veh))
sql = f"""
    SELECT vehicle, datetime, driver, speed, x, y, heading,
           ignition, aircon, door_up, door_down
    FROM   gps_raw
    WHERE  event_date BETWEEN '{START}' AND '{END}'
      AND  vehicle IN ({ph})
    ORDER BY datetime
"""
print("[extract] querying Doris (sorted by datetime) ...")
df = pd.read_sql(sql, conn, params=veh)
conn.close()
print(f"[extract] {len(df):,} rows; datetime range "
      f"{int(df.datetime.min())}..{int(df.datetime.max())}")

# 3. write zero-padded chunks IN TIME ORDER (lexicographic name == temporal)
for p in OUT.glob("part-*.csv"):
    p.unlink()
parts = []
for i, start in enumerate(range(0, len(df), CHUNK)):
    chunk = df.iloc[start:start + CHUNK]
    fn = f"part-{i:05d}.csv"
    chunk.to_csv(OUT / fn, index=False)
    parts.append({"file": fn, "rows": len(chunk),
                  "t0": int(chunk.datetime.iloc[0]), "t1": int(chunk.datetime.iloc[-1])})
json.dump({"start_date": START, "end_date": END, "total_rows": int(len(df)),
           "sorted_by": "datetime", "chunk_rows": CHUNK, "n_vehicles": len(veh),
           "parts": parts}, open(OUT / "manifest.json", "w"), indent=2)
print(f"[extract] wrote {len(parts)} sorted chunks -> {OUT}")
