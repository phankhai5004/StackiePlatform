"""
Kafka producer: two modes:

  1. --csv-dir   (recommended for benchmarks)
     Reads pre-exported partitioned CSV files (data/<slice>/part-*.csv).
     One thread per partition file → high throughput, no Doris dependency.
     Export first: uv run python bm_kafka_spark/export_to_csv.py --slice medium

  2. --slice / --start-date  (legacy: live Doris SSCursor)
     Reads directly from stackie.gps_raw at ~900 rps (SSCursor bottleneck).

Key by vehicle → same vehicle always lands on same Kafka partition.

Usage:
    # CSV mode (fast, reproducible — use for benchmarks)
    uv run python engines/producer/producer.py --csv-dir data/medium --rate-rps 10000

    # Doris live mode (legacy)
    uv run python engines/producer/producer.py --slice medium --rate-rps 10000
"""
import argparse
import csv
import json
import os
import sys
import threading
import time
from pathlib import Path

# Realtime mode: overwrite event_t with wall-clock at ingest so event-time
# advances with wall-clock. Used by the latency benchmark (short real-time
# windows) where accelerated historical replay would otherwise make e2e
# latency meaningless. Accuracy is not evaluated in this mode (no matching
# event-time oracle).
PRODUCER_REALTIME = os.environ.get("PRODUCER_REALTIME") == "1"

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Producer
from tqdm import tqdm

from stackie.common import KAFKA_BOOTSTRAP, KAFKA_TOPIC, SLICES

PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP,
    "compression.type": "zstd",
    "linger.ms": 20,
    "batch.size": 131072,
    "queue.buffering.max.messages": 500000,
}


def delivery_cb(err, msg):
    if err:
        print(f"[producer] delivery error: {err}", file=sys.stderr)


def _row_to_msg(row: dict, emit_t: float) -> dict:
    if PRODUCER_REALTIME:
        event_t = int(emit_t)               # event-time = wall-clock ingest time
    else:
        event_t = int(float(row["datetime"])) if row.get("datetime") else 0
    return {
        "vehicle":   row["vehicle"],
        "driver":    row.get("driver", ""),
        "event_t":   event_t,
        "emit_t":    emit_t,
        "x":         float(row["x"] or 0),
        "y":         float(row["y"] or 0),
        "speed":     float(row["speed"] or 0),
        "heading":   int(float(row["heading"] or 0)),
        "ignition":  row.get("ignition", "") in ("1", "True", "true"),
        "aircon":    row.get("aircon",   "") in ("1", "True", "true"),
        "door_up":   row.get("door_up",  "") in ("1", "True", "true"),
        "door_down": row.get("door_down","") in ("1", "True", "true"),
    }


# ── CSV mode ─────────────────────────────────────────────────────────────────

def _partition_worker(csv_path: Path, prod: Producer, topic: str,
                      rate_rps: int, total_counter: list,
                      t0: float, lock: threading.Lock,
                      stop_event: threading.Event) -> None:
    """One thread per CSV partition file."""
    with open(csv_path, newline="") as f:
        reader = csv.DictReader(f)
        local_n = 0
        for row in reader:
            if stop_event.is_set():
                break
            emit_t = time.time()
            msg = _row_to_msg(row, emit_t)
            prod.produce(
                topic,
                value=json.dumps(msg).encode(),
                key=row["vehicle"].encode(),
                callback=delivery_cb,
            )
            local_n += 1
            if local_n % 5000 == 0:
                prod.poll(0)

            # Always track total; rate-limit every 50 rows
            if local_n % 50 == 0:
                with lock:
                    total_counter[0] += 50
                    n_global = total_counter[0]
                if rate_rps > 0:
                    target_t = t0 + n_global / rate_rps
                    lag = target_t - time.time()
                    if lag > 0:
                        time.sleep(lag)


def run_csv(csv_dir: Path, rate_rps: int, topic: str,
            dry_run: bool = False) -> None:
    part_files = sorted(csv_dir.glob("part-*.csv"))
    if not part_files:
        print(f"[producer] no part-*.csv files in {csv_dir}", file=sys.stderr)
        sys.exit(1)

    total_rows = sum(
        sum(1 for _ in open(p)) - 1  # subtract header
        for p in part_files
    )
    print(f"[producer] CSV mode: {len(part_files)} partitions, "
          f"{total_rows:,} rows, target {rate_rps:,} rps → {topic}")

    if dry_run:
        print("[producer] dry-run, no Kafka produce")
        return

    prod = Producer(PRODUCER_CONFIG)
    lock = threading.Lock()
    total_counter = [0]
    stop_event = threading.Event()
    t0 = time.time()

    threads = [
        threading.Thread(
            target=_partition_worker,
            args=(p, prod, topic, rate_rps, total_counter, t0, lock, stop_event),
            daemon=True,
        )
        for p in part_files
    ]

    with tqdm(total=total_rows, unit="ev", unit_scale=True, mininterval=2) as pbar:
        for t in threads:
            t.start()

        while any(t.is_alive() for t in threads):
            time.sleep(0.5)
            with lock:
                pbar.n = total_counter[0]
            pbar.refresh()

        for t in threads:
            t.join()

    prod.flush()
    elapsed = time.time() - t0
    n = total_counter[0]
    print(f"[producer] done: {n:,} events in {elapsed:.1f}s ({n/elapsed:,.0f} actual rps)")


# ── Ordered CSV mode (single thread, preserves global time order) ────────────

def run_csv_ordered(csv_dir: Path, rate_rps: int, topic: str,
                    dry_run: bool = False) -> None:
    """Replay time-SORTED chunks (from extract_medium_sorted.py) on ONE thread,
    in filename order, so Kafka receives events in chronological order. Use this
    for the live demo / any real-time top-K-over-time view."""
    part_files = sorted(csv_dir.glob("part-*.csv"))
    if not part_files:
        print(f"[producer] no part-*.csv in {csv_dir}", file=sys.stderr)
        sys.exit(1)
    total_rows = sum(sum(1 for _ in open(p)) - 1 for p in part_files)
    print(f"[producer] ORDERED mode: {len(part_files)} sorted chunks, "
          f"{total_rows:,} rows, target {rate_rps:,} rps -> {topic}")
    if dry_run:
        print("[producer] dry-run, no Kafka produce")
        return

    prod = Producer(PRODUCER_CONFIG)
    t0 = time.time()
    n = 0
    with tqdm(total=total_rows, unit="ev", unit_scale=True, mininterval=2) as pbar:
        for path in part_files:                       # files already in time order
            with open(path, newline="") as f:
                for row in csv.DictReader(f):          # rows already in time order
                    emit_t = time.time()
                    msg = _row_to_msg(row, emit_t)
                    prod.produce(topic, value=json.dumps(msg).encode(),
                                 key=row["vehicle"].encode(), callback=delivery_cb)
                    n += 1
                    if n % 5000 == 0:
                        prod.poll(0)
                    pbar.update(1)
                    if rate_rps > 0 and n % 50 == 0:
                        lag = (t0 + n / rate_rps) - time.time()
                        if lag > 0:
                            time.sleep(lag)
    prod.flush()
    elapsed = time.time() - t0
    print(f"[producer] done: {n:,} events in {elapsed:.1f}s ({n/elapsed:,.0f} actual rps)")


# ── Doris live mode (legacy) ──────────────────────────────────────────────────

def run_doris(start_date: str, end_date: str, vehicle_limit: int | None,
              rate_rps: int, topic: str, dry_run: bool = False) -> None:
    import pymysql
    from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

    QUERY = """
    SELECT vehicle, datetime, driver, speed, x, y, heading,
           ignition, aircon, door_up, door_down
    FROM   stackie.gps_raw
    WHERE  event_date BETWEEN %s AND %s
      {vehicle_clause}
    ORDER BY datetime
    """

    db = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="stackie",
        cursorclass=pymysql.cursors.SSCursor,
        read_timeout=7200,
    )
    prod = Producer(PRODUCER_CONFIG)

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
        if not vehicles:
            print("[producer] no vehicles found, exiting")
            return
        placeholders = ",".join(["%s"] * len(vehicles))
        vehicle_clause = f"AND vehicle IN ({placeholders})"
        params = (start_date, end_date, *vehicles)

    sql = QUERY.format(vehicle_clause=vehicle_clause)

    with db.cursor() as cur:
        cur.execute(sql, params)
        print(f"[producer] Doris mode — streaming at {rate_rps} rps to {topic}")
        t0 = time.time()
        n = 0
        with tqdm(unit="ev", unit_scale=True, mininterval=2) as pbar:
            for row in cur:
                emit_t = time.time()
                msg = {
                    "vehicle":   row[0],
                    "driver":    row[2],
                    "event_t":   int(row[1]),
                    "emit_t":    emit_t,
                    "x":         float(row[4] or 0),
                    "y":         float(row[5] or 0),
                    "speed":     float(row[3] or 0),
                    "heading":   int(row[6] or 0),
                    "ignition":  bool(row[7]),
                    "aircon":    bool(row[8]),
                    "door_up":   bool(row[9]),
                    "door_down": bool(row[10]),
                }
                if not dry_run:
                    prod.produce(topic, value=json.dumps(msg).encode(),
                                 key=row[0].encode(), callback=delivery_cb)
                    if n % 5000 == 0:
                        prod.poll(0)
                n += 1
                pbar.update(1)
                if rate_rps > 0 and n % 100 == 0:
                    target_t = t0 + n / rate_rps
                    lag = target_t - time.time()
                    if lag > 0:
                        time.sleep(lag)

    prod.flush()
    elapsed = time.time() - t0
    print(f"[producer] done: {n:,} events in {elapsed:.1f}s ({n/elapsed:,.0f} actual rps)")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="UFMS Kafka producer")
    src = ap.add_mutually_exclusive_group(required=True)
    src.add_argument("--csv-dir", type=Path, metavar="DIR",
                     help="Directory of part-*.csv files (from export_to_csv.py); "
                          "vehicle-partitioned, replayed in parallel (unordered)")
    src.add_argument("--ordered-dir", type=Path, metavar="DIR",
                     help="Time-sorted chunks (from extract_medium_sorted.py); "
                          "single-thread, preserves chronological order")
    src.add_argument("--slice",   choices=["small", "medium", "large"])
    src.add_argument("--start-date", metavar="YYYY-MM-DD")

    ap.add_argument("--end-date",      metavar="YYYY-MM-DD")
    ap.add_argument("--vehicle-limit", type=int, default=None)
    ap.add_argument("--rate-rps",      type=int, default=10_000)
    ap.add_argument("--topic",         default=KAFKA_TOPIC)
    ap.add_argument("--dry-run",       action="store_true")
    args = ap.parse_args()

    if args.ordered_dir:
        run_csv_ordered(args.ordered_dir, args.rate_rps, args.topic, args.dry_run)
    elif args.csv_dir:
        run_csv(args.csv_dir, args.rate_rps, args.topic, args.dry_run)
    elif args.slice:
        start, end, vlim = SLICES[args.slice]
        vlim = args.vehicle_limit if args.vehicle_limit is not None else vlim
        run_doris(start, end, vlim, args.rate_rps, args.topic, args.dry_run)
    else:
        if not args.end_date:
            ap.error("--start-date requires --end-date")
        run_doris(args.start_date, args.end_date, args.vehicle_limit,
                  args.rate_rps, args.topic, args.dry_run)


if __name__ == "__main__":
    main()
