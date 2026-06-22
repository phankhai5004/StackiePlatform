#!/usr/bin/env python3
"""
Platform ingest sampler (Axis 1a/1b of docs/platform_benchmark_plan.md, and the
sampling backbone reused by bench/run_platform_fault.sh for Axis 4a).

Every --interval seconds it records, for the sink under test:
  * rows(t)  -- committed row count of the streaming sink
  * lag      -- Kafka consumer-group backlog (records), when a group is given

and at the end derives:
  * write_rps      = (rows(t_last) - rows(t_first)) / (t_last - t_first)   [rows/s]
  * lag_records    = mean backlog;  peak_lag_records = max backlog
  * tput_drop_pct / recovery_s when --fault-at is given (fault-recovery mode)

Counting is sink-native and needs NO Spark in the loop:
  * doris   -> pymysql SELECT COUNT(*) on the target table (MySQL 9030)
  * iceberg -> the latest snapshot's `total-records` parsed straight from the
               table's newest *.metadata.json on RustFS via boto3 (cheap, no job)

Outputs two files next to --out:
  <out>            timeseries CSV: t_unix,elapsed_s,rows,lag
  <out>.summary    one-line CSV: write_rps,lag_records,peak_lag_records,
                                 tput_drop_pct,recovery_s,rows_first,rows_last

  uv run python bench/platform_sampler.py --sink doris  --duration 300 --out ts.csv
  uv run python bench/platform_sampler.py --sink iceberg --engine flink \
      --group lakehouse-flink --duration 300 --out ts.csv
"""
import argparse
import json
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

KAFKA_BIN = "/opt/kafka/bin"
S3_ENDPOINT = "http://stackie1:9000"
S3_BUCKET = "stackie"
S3_KEY, S3_SECRET = "stackie", DORIS_PASS
# warehouse root from cluster/install_gravitino.sh: s3://stackie/lakehouse/iceberg
ICEBERG_WAREHOUSE_PREFIX = "lakehouse/iceberg"

DORIS_TABLE = "platform_cells_speed"      # default streaming sink target


# ── sink-native row counters ───────────────────────────────────────────────────

def _doris_conn():
    import pymysql
    return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)


def doris_count(table: str) -> int:
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute(f"SELECT COUNT(*) FROM {DORIS_DB}.{table}")
            n = c.fetchone()[0]
        db.close()
        return int(n)
    except Exception as e:
        print(f"[sampler] doris count error: {str(e)[:120]}", file=sys.stderr)
        return -1


def _s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=S3_ENDPOINT,
                        aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET,
                        config=Config(s3={"addressing_style": "path"}))


def iceberg_table_prefix(engine: str) -> str:
    """S3 key prefix of the Iceberg table the given engine writes."""
    tbl = "platform_cells_flink" if engine == "flink" else "platform_cells"
    return f"{ICEBERG_WAREHOUSE_PREFIX}/ufms/{tbl}"


def iceberg_count(engine: str) -> int:
    """total-records of the latest snapshot, read from the newest metadata.json.

    Iceberg writes vNNN-<uuid>.metadata.json on every commit; the most recently
    modified one is current. Its last snapshot's summary carries total-records, so
    we get the committed row count without spinning up Spark."""
    try:
        s3 = _s3_client()
        prefix = f"{iceberg_table_prefix(engine)}/metadata/"
        newest, newest_t = None, None
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=S3_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".metadata.json"):
                    if newest_t is None or obj["LastModified"] > newest_t:
                        newest, newest_t = obj["Key"], obj["LastModified"]
        if newest is None:
            return 0
        body = s3.get_object(Bucket=S3_BUCKET, Key=newest)["Body"].read()
        meta = json.loads(body)
        snaps = meta.get("snapshots", [])
        if not snaps:
            return 0
        return int(snaps[-1].get("summary", {}).get("total-records", 0))
    except Exception as e:
        print(f"[sampler] iceberg count error: {str(e)[:120]}", file=sys.stderr)
        return -1


# ── kafka consumer lag (records) ────────────────────────────────────────────────

def kafka_lag(group: str, bootstrap: str) -> int:
    """Sum of LAG across partitions for a consumer group (Flink: lakehouse-flink).

    Spark Structured Streaming keeps offsets in its own checkpoint, not a Kafka
    group, so lag is reported only when --group is supplied."""
    if not group:
        return -1
    try:
        out = subprocess.check_output(
            [f"{KAFKA_BIN}/kafka-consumer-groups.sh", "--bootstrap-server", bootstrap,
             "--describe", "--group", group],
            text=True, stderr=subprocess.DEVNULL, timeout=15)
    except Exception:
        return -1
    total = 0
    for line in out.splitlines()[1:]:
        f = line.split()
        if len(f) >= 6 and f[5].lstrip("-").isdigit():
            total += int(f[5])
    return total


# ── main loop ──────────────────────────────────────────────────────────────────

def counter_for(sink: str, engine: str, table: str):
    if sink == "doris":
        return lambda: doris_count(table)
    if sink == "iceberg":
        return lambda: iceberg_count(engine)
    raise ValueError(sink)


def main():
    ap = argparse.ArgumentParser(description="platform ingest sampler (write_rps + lag)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=DORIS_TABLE, help="doris target table")
    ap.add_argument("--group", default="", help="kafka consumer group (Flink); blank = no lag")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--duration", type=float, default=300.0)
    ap.add_argument("--fault-at", type=float, default=0.0,
                    help="elapsed s at which a fault is injected (enables recovery metrics)")
    ap.add_argument("--baseline-window-s", type=float, default=30.0,
                    help="pre-fault window used as the throughput baseline")
    ap.add_argument("--out", required=True, help="timeseries CSV path")
    args = ap.parse_args()

    count = counter_for(args.sink, args.engine, args.table)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    samples = []  # (t_unix, elapsed, rows, lag)
    t0 = time.time()
    end = t0 + args.duration
    with out.open("w") as fp:
        fp.write("t_unix,elapsed_s,rows,lag\n")
        while time.time() < end:
            t = time.time()
            rows = count()
            lag = kafka_lag(args.group, args.bootstrap)
            samples.append((t, t - t0, rows, lag))
            fp.write(f"{t:.3f},{t-t0:.1f},{rows},{lag}\n")
            fp.flush()
            sleep = args.interval - (time.time() - t)
            if sleep > 0:
                time.sleep(sleep)

    # ── derive summary ──────────────────────────────────────────────────────────
    good = [s for s in samples if s[2] >= 0]
    write_rps = 0.0
    if len(good) >= 2:
        (t_a, _, r_a, _), (t_b, _, r_b, _) = good[0], good[-1]
        if t_b > t_a:
            write_rps = max(0.0, (r_b - r_a) / (t_b - t_a))
    lags = [s[3] for s in samples if s[3] >= 0]
    lag_mean = sum(lags) / len(lags) if lags else -1
    lag_peak = max(lags) if lags else -1

    # fault-recovery derivation (Axis 4a): pre-fault baseline write_rps vs the dip
    tput_drop_pct, recovery_s = "", ""
    if args.fault_at > 0 and len(good) >= 4:
        pre = [s for s in good if s[1] < args.fault_at]
        post = [s for s in good if s[1] >= args.fault_at]
        def rate_over(seg):
            if len(seg) < 2 or seg[-1][0] <= seg[0][0]:
                return 0.0
            return max(0.0, (seg[-1][2] - seg[0][2]) / (seg[-1][0] - seg[0][0]))
        base = rate_over([s for s in pre if s[1] >= args.fault_at - args.baseline_window_s] or pre)
        # interval-by-interval rate after the fault; recovery = first time it climbs
        # back to >= 90% of baseline and stays for two consecutive intervals.
        min_rate = base
        recov_elapsed = None
        for i in range(1, len(post)):
            dt = post[i][0] - post[i-1][0]
            if dt <= 0:
                continue
            r = max(0.0, (post[i][2] - post[i-1][2]) / dt)
            min_rate = min(min_rate, r)
            if base > 0 and r >= 0.9 * base and recov_elapsed is None:
                recov_elapsed = post[i][1] - args.fault_at
        if base > 0:
            tput_drop_pct = round(100.0 * (1 - min_rate / base), 1)
        recovery_s = round(recov_elapsed, 1) if recov_elapsed is not None else ""

    summary = out.with_suffix(out.suffix + ".summary")
    with summary.open("w") as fp:
        fp.write("write_rps,lag_records,peak_lag_records,tput_drop_pct,recovery_s,"
                 "rows_first,rows_last\n")
        fp.write(f"{write_rps:.1f},{lag_mean},{lag_peak},{tput_drop_pct},{recovery_s},"
                 f"{good[0][2] if good else -1},{good[-1][2] if good else -1}\n")
    print(f"[sampler] {args.sink}/{args.engine} write_rps={write_rps:.0f} "
          f"lag_mean={lag_mean} lag_peak={lag_peak} "
          f"drop={tput_drop_pct} recovery_s={recovery_s} -> {summary}")


if __name__ == "__main__":
    main()
