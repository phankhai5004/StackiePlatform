"""
Export Doris gps_raw slice to partitioned CSV files for use by CSV-based producer.

Partitions by hash(vehicle) % N so each vehicle always lands in the same
partition file — consistent with Kafka keying by vehicle.

Usage:
    uv run python bm_kafka_spark/export_to_csv.py --slice small   --partitions 12
    uv run python bm_kafka_spark/export_to_csv.py --slice medium  --partitions 12
    uv run python bm_kafka_spark/export_to_csv.py --slice large   --partitions 12 --max-rows 5000000

Output:
    data/<slice>/part-000.csv … part-<N-1>.csv
    data/<slice>/manifest.json   (row counts, vehicle counts per partition)
"""
import argparse
import csv
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

import pymysql

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, SLICES,
)

QUERY = """
SELECT vehicle, datetime, driver, speed, x, y, heading,
       ignition, aircon, door_up, door_down
FROM   stackie.gps_raw
WHERE  event_date BETWEEN %s AND %s
  {vehicle_clause}
{limit_clause}
"""

FIELDS = ["vehicle", "datetime", "driver", "speed", "x", "y",
          "heading", "ignition", "aircon", "door_up", "door_down"]


def export(start_date: str, end_date: str, vehicle_limit: int | None,
           n_partitions: int, out_dir: Path, max_rows: int) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    db = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="stackie",
        cursorclass=pymysql.cursors.SSCursor,
        read_timeout=7200,
    )

    vehicle_clause = ""
    params: tuple = (start_date, end_date)

    if vehicle_limit:
        with db.cursor(pymysql.cursors.DictCursor) as c:
            c.execute(
                "SELECT DISTINCT vehicle FROM stackie.gps_raw "
                "WHERE event_date BETWEEN %s AND %s LIMIT %s",
                (start_date, end_date, vehicle_limit),
            )
            vehicles = [r["vehicle"] for r in c.fetchall()]
        placeholders = ",".join(["%s"] * len(vehicles))
        vehicle_clause = f"AND vehicle IN ({placeholders})"
        params = (start_date, end_date, *vehicles)

    limit_clause = f"LIMIT {max_rows}" if max_rows > 0 else ""
    sql = QUERY.format(vehicle_clause=vehicle_clause, limit_clause=limit_clause)

    # Open all partition files
    writers: list[csv.writer] = []
    handles = []
    for i in range(n_partitions):
        fh = open(out_dir / f"part-{i:03d}.csv", "w", newline="", buffering=1 << 20)
        w = csv.writer(fh)
        w.writerow(FIELDS)
        writers.append(w)
        handles.append(fh)

    partition_rows   = [0] * n_partitions
    partition_vehicles: list[set] = [set() for _ in range(n_partitions)]

    print(f"[export] querying Doris {start_date}..{end_date} "
          f"vehicle_limit={vehicle_limit} max_rows={max_rows or 'unlimited'}")
    t0 = time.time()
    total = 0

    with db.cursor() as cur:
        cur.execute(sql, params)
        for row in cur:
            vehicle = row[0]
            pid = hash(vehicle) % n_partitions
            writers[pid].writerow(row)
            partition_rows[pid] += 1
            partition_vehicles[pid].add(vehicle)
            total += 1
            if total % 500_000 == 0:
                elapsed = time.time() - t0
                print(f"  {total:,} rows  ({total/elapsed:,.0f} rows/s)")

    for fh in handles:
        fh.close()

    elapsed = time.time() - t0
    print(f"[export] done: {total:,} rows in {elapsed:.1f}s ({total/elapsed:,.0f} rows/s)")

    manifest = {
        "start_date":   start_date,
        "end_date":     end_date,
        "n_partitions": n_partitions,
        "total_rows":   total,
        "partitions": [
            {
                "file":     f"part-{i:03d}.csv",
                "rows":     partition_rows[i],
                "vehicles": len(partition_vehicles[i]),
            }
            for i in range(n_partitions)
        ],
    }
    with open(out_dir / "manifest.json", "w") as f:
        json.dump(manifest, f, indent=2)
    print(f"[export] manifest → {out_dir / 'manifest.json'}")
    for i, p in enumerate(manifest["partitions"]):
        print(f"  part-{i:03d}.csv  {p['rows']:>8,} rows  {p['vehicles']:>4} vehicles")


def main():
    ap = argparse.ArgumentParser(description="Export Doris slice to partitioned CSV")
    group = ap.add_mutually_exclusive_group()
    group.add_argument("--slice", choices=["small", "medium", "large"])
    group.add_argument("--start-date", metavar="YYYY-MM-DD")
    ap.add_argument("--end-date", metavar="YYYY-MM-DD")
    ap.add_argument("--vehicle-limit", type=int, default=None)
    ap.add_argument("--partitions", type=int, default=12,
                    help="Number of output CSV files (default: 12, matches Kafka partitions)")
    ap.add_argument("--output-dir", type=Path, default=None,
                    help="Output directory (default: data/<slice>/)")
    ap.add_argument("--max-rows", type=int, default=0,
                    help="Cap total rows (0 = unlimited, use for large slice)")
    args = ap.parse_args()

    if args.slice:
        start, end, vlim = SLICES[args.slice]
        vlim = args.vehicle_limit if args.vehicle_limit is not None else vlim
        out_dir = args.output_dir or Path(__file__).parent.parent / "data" / args.slice
    else:
        if not args.start_date or not args.end_date:
            ap.error("Provide --slice OR both --start-date and --end-date")
        start, end, vlim = args.start_date, args.end_date, args.vehicle_limit
        out_dir = args.output_dir or Path(__file__).parent.parent / "data" / "custom"

    export(start, end, vlim, args.partitions, out_dir, args.max_rows)


if __name__ == "__main__":
    main()
