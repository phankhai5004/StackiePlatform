#!/usr/bin/env python3
"""
Raw-shape delivery correctness after a fault (Axis 4a of docs/platform_benchmark_plan.md).

A raw pass-through sink commits one row per input event, so a mid-stream fault can show up
as data loss (an at-least-once violation) or duplication (non-idempotent reprocessing) --
a property the windowed H3-cell aggregate shape hides. This checker reconciles the committed
row count against what a clean run would commit:

    expected        = passes * rows_per_pass(slice)      # rows_per_pass = CSV rows that pass
                                                          # the sink's HCMC bbox filter
    committed_delta = count(after drain) - baseline_count # baseline captured pre-producer
    missing_rows    = max(0, expected - committed_delta)  # loss
    duplicate_rows  = max(0, committed_delta - expected)  # dup
    exactly_once    = committed_delta == expected

Why count-reconciliation and not a (vehicle, event_t) key join: under PRODUCER_REALTIME=1 the
producer stamps event_t = wall-clock SECONDS, so (vehicle, event_t) is NOT unique (many
events per vehicle per second, produced on parallel threads), and the sink filters to the
HCMC bbox, so committed != raw Kafka offset count. A bounded K-pass producer makes `expected`
exact (rows_per_pass is a slice constant), and using the delta against a pre-producer baseline
makes it robust to a pre-existing (non-truncated) table.

CAVEAT: for the broker-kill fault the Kafka producer (no idempotence configured) can itself
re-send on broker recovery, adding duplicates independent of the sink; the metric is cleanest
for the executor-kill and netem sink-side faults. Disclosed in the plan.

Reuses the sink-native counters + lag reader from bench/platform_sampler.py (no Spark in the
loop: doris via pymysql COUNT(*), iceberg via the latest snapshot's total-records).

Usage (call AFTER the producer's K passes have all been sent; it drains, then measures):
    uv run python bench/raw_recovery_check.py --sink doris \
        --passes 6 --slice medium --baseline-count 0 --out check.csv
    uv run python bench/raw_recovery_check.py --sink iceberg --engine spark \
        --passes 6 --slice medium --baseline-count 12345 --out check.csv
"""
import argparse
import csv
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))          # bench/ -> platform_sampler
sys.path.insert(0, str(Path(__file__).parent.parent))   # repo root -> stackie

from platform_sampler import counter_for, kafka_lag
from stackie.common import KAFKA_BOOTSTRAP

# HCMC bounding box -- MUST match engines/spark/lakehouse_sink.py (x = lon, y = lat).
BBOX_X = (106.30, 107.05)
BBOX_Y = (10.35, 11.20)

DEFAULT_RAW_TABLE = {"doris": "platform_raw_speed", "iceberg": "platform_raw"}


def _in_bbox(x: float, y: float) -> bool:
    return BBOX_X[0] <= x <= BBOX_X[1] and BBOX_Y[0] <= y <= BBOX_Y[1]


def rows_per_pass(slice_name: str) -> int:
    """CSV rows of data/<slice> that pass the sink's bbox filter = rows committed per full
    pass under clean delivery. Cached to data/<slice>/.bbox_rows.json so it is counted once."""
    d = Path("data") / slice_name
    cache = d / ".bbox_rows.json"
    if cache.exists():
        return int(json.loads(cache.read_text())["rows"])
    parts = sorted(d.glob("part-*.csv"))
    if not parts:
        print(f"[check] no part-*.csv in {d}", file=sys.stderr)
        sys.exit(2)
    n = 0
    for p in parts:
        with open(p, newline="") as f:
            for row in csv.DictReader(f):
                try:
                    x = float(row.get("x") or 0)
                    y = float(row.get("y") or 0)
                except ValueError:
                    continue
                if _in_bbox(x, y):
                    n += 1
    cache.write_text(json.dumps({"rows": n, "slice": slice_name}))
    return n


def wait_drain(count, group, bootstrap, interval, stable_needed, lag_threshold, timeout):
    """Poll until the committed count is unchanged for `stable_needed` consecutive reads and
    (when a group is given) lag <= threshold, or `timeout` s elapse.

    `stable_needed * interval` MUST exceed one sink commit cadence (spark trigger / flink
    window), otherwise a between-commit lull reads as drained. Returns (count, drained)."""
    t0 = time.time()
    last = None
    stable = 0
    while time.time() - t0 < timeout:
        c = count()
        lag = kafka_lag(group, bootstrap) if group else 0
        if c >= 0 and c == last:
            stable += 1
        else:
            stable = 0
        if c >= 0:
            last = c
        lag_ok = (not group) or (0 <= lag <= lag_threshold)
        if stable >= stable_needed and lag_ok and last is not None:
            return last, True
        time.sleep(interval)
    return last, False


def main():
    ap = argparse.ArgumentParser(description="raw-shape delivery correctness after a fault")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default="", help="committed table (default: raw table for the sink)")
    ap.add_argument("--group", default="", help="kafka consumer group for the drain/lag gate (Flink)")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    exp = ap.add_mutually_exclusive_group(required=True)
    exp.add_argument("--expected", type=int, help="expected committed rows (clean delivery)")
    exp.add_argument("--passes", type=int, help="number of full producer passes of --slice")
    ap.add_argument("--slice", default="medium", help="slice under --passes (rows_per_pass source)")
    ap.add_argument("--baseline-count", type=int, default=0,
                    help="committed count captured just before the producer started")
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--stable-samples", type=int, default=8,
                    help="consecutive flat-count reads to call it drained; "
                         "stable-samples*interval must exceed the sink commit cadence")
    ap.add_argument("--lag-threshold", type=int, default=100)
    ap.add_argument("--drain-timeout", type=float, default=180.0)
    ap.add_argument("--out", default="", help="summary CSV path (also printed to stdout)")
    args = ap.parse_args()

    table = args.table or DEFAULT_RAW_TABLE[args.sink]
    count = counter_for(args.sink, args.engine, table)

    if args.passes is not None:
        rpp = rows_per_pass(args.slice)
        expected = args.passes * rpp
    else:
        rpp = -1
        expected = args.expected

    final, drained = wait_drain(count, args.group, args.bootstrap, args.interval,
                                args.stable_samples, args.lag_threshold, args.drain_timeout)
    if final is None or final < 0:
        print("[check] could not read committed count", file=sys.stderr)
        sys.exit(1)

    committed_delta = final - args.baseline_count
    missing = max(0, expected - committed_delta)
    duplicate = max(0, committed_delta - expected)
    exactly_once = int(committed_delta == expected)

    hdr = ("sink,engine,table,slice,passes,rows_per_pass,expected,baseline_count,"
           "committed_final,committed_delta,missing_rows,duplicate_rows,exactly_once,drained")
    line = (f"{args.sink},{args.engine},{table},{args.slice},"
            f"{args.passes if args.passes is not None else ''},{rpp},{expected},"
            f"{args.baseline_count},{final},{committed_delta},{missing},{duplicate},"
            f"{exactly_once},{int(drained)}")
    if args.out:
        Path(args.out).parent.mkdir(parents=True, exist_ok=True)
        Path(args.out).write_text(hdr + "\n" + line + "\n")
    print("[check] " + line)
    if not drained:
        print("[check] WARNING: stream did not drain within --drain-timeout; "
              "counts may be premature", file=sys.stderr)


if __name__ == "__main__":
    main()
