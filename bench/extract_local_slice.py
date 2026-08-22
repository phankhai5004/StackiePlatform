#!/usr/bin/env python3
"""Extract the medium slice into time-SORTED CSV chunks from a LOCAL DuckDB file.

Offline twin of `bench/extract_medium_sorted.py`, which pulls the same slice from
Doris on the cluster. Same output contract -- `data/medium_sorted/part-NNNNN.csv`,
100k rows per chunk, globally ordered by `datetime` (epoch seconds, ascending), plus
`manifest.json` -- so `producer.py --ordered-dir` replays it in chronological order.

Source is the local ingest DuckDB (`filtered` / `waypoints`, same schema as
`stackie.gps_raw`), so the whole live demo runs with no cluster and no VPN.

Divergence from the cluster extract: the canonical 50-vehicle set of `data/medium`
lives in CSVs on bd and cannot be recovered offline, so vehicles here are the top-N
by row count inside the HCMC bbox over the window. Row count therefore will not match
the cluster slice's 1,095,348 exactly.

    uv run python bench/extract_local_slice.py
    uv run python bench/extract_local_slice.py --vehicles 120 --out data/demo_slice
"""
import argparse
import json
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_DB = "/home/khai/Desktop/DATN/ufms.duckdb"
CHUNK = 100_000
# same HCMC bbox the Spark live job filters on (engines/spark/live_demo.py)
BBOX = dict(xmin=106.30, xmax=107.05, ymin=10.35, ymax=11.20)
# producer.py reads exactly these columns out of each CSV row
COLS = ["vehicle", "datetime", "driver", "speed", "x", "y", "heading",
        "ignition", "aircon", "door_up", "door_down"]


def main() -> None:
    ap = argparse.ArgumentParser(description="Build a sorted replay slice from local DuckDB")
    ap.add_argument("--db", default=DEFAULT_DB)
    ap.add_argument("--table", default="filtered", choices=["filtered", "waypoints"])
    ap.add_argument("--out", type=Path, default=ROOT / "data" / "medium_sorted")
    ap.add_argument("--start", default="2025-06-16")
    ap.add_argument("--end", default="2025-06-22")
    ap.add_argument("--vehicles", type=int, default=50,
                    help="keep the N busiest vehicles in the window (0 = all)")
    ap.add_argument("--threads", type=int, default=6)
    args = ap.parse_args()

    out: Path = args.out
    out.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(args.db, read_only=True)
    con.execute(f"SET threads={args.threads}")

    where = f"""
        event_date BETWEEN DATE '{args.start}' AND DATE '{args.end}'
        AND x BETWEEN {BBOX['xmin']} AND {BBOX['xmax']}
        AND y BETWEEN {BBOX['ymin']} AND {BBOX['ymax']}
    """

    veh_filter = ""
    if args.vehicles:
        vehicles = [r[0] for r in con.sql(f"""
            SELECT vehicle FROM {args.table} WHERE {where}
            GROUP BY vehicle ORDER BY COUNT(*) DESC LIMIT {args.vehicles}
        """).fetchall()]
        if not vehicles:
            raise SystemExit(f"[extract] no vehicles in {args.start}..{args.end}")
        lst = ",".join("'" + v.replace("'", "''") + "'" for v in vehicles)
        veh_filter = f"AND vehicle IN ({lst})"
        print(f"[extract] {len(vehicles)} busiest vehicles selected")

    print(f"[extract] reading {args.table} from {args.db} ...")
    df = con.sql(f"""
        SELECT vehicle,
               CAST(datetime AS BIGINT)              AS datetime,
               COALESCE(driver, '')                  AS driver,
               COALESCE(speed, 0)                    AS speed,
               x, y,
               CAST(COALESCE(heading, 0) AS BIGINT)  AS heading,
               CAST(COALESCE(ignition, 0) AS BIGINT) AS ignition,
               CAST(COALESCE(aircon, 0) AS BIGINT)   AS aircon,
               CAST(COALESCE(door_up, 0) AS BIGINT)  AS door_up,
               CAST(COALESCE(door_down, 0) AS BIGINT) AS door_down
        FROM {args.table}
        WHERE {where} {veh_filter}
        ORDER BY datetime
    """).df()
    con.close()

    if df.empty:
        raise SystemExit("[extract] slice is empty, nothing written")
    df = df[COLS]
    print(f"[extract] {len(df):,} rows; datetime range "
          f"{int(df.datetime.min())}..{int(df.datetime.max())}")

    for p in out.glob("part-*.csv"):
        p.unlink()
    parts = []
    for i, start in enumerate(range(0, len(df), CHUNK)):
        chunk = df.iloc[start:start + CHUNK]
        fn = f"part-{i:05d}.csv"                 # lexicographic name == temporal order
        chunk.to_csv(out / fn, index=False)
        parts.append({"file": fn, "rows": len(chunk),
                      "t0": int(chunk.datetime.iloc[0]),
                      "t1": int(chunk.datetime.iloc[-1])})

    json.dump({"source": f"duckdb:{args.db}:{args.table}",
               "start_date": args.start, "end_date": args.end,
               "bbox": BBOX, "total_rows": int(len(df)), "sorted_by": "datetime",
               "chunk_rows": CHUNK, "n_vehicles": int(df.vehicle.nunique()),
               "parts": parts}, open(out / "manifest.json", "w"), indent=2)
    print(f"[extract] wrote {len(parts)} sorted chunks -> {out}")


if __name__ == "__main__":
    main()
