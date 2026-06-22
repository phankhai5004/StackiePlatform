#!/usr/bin/env python3
"""
Freshness probe -- Axis 1c of docs/platform_benchmark_plan.md.

End-to-end visibility latency: time from an event being emitted by the producer to
the aggregate that contains it becoming query-visible. This metric separates a
warehouse from a lakehouse, because Doris commits on the connector Stream Load while
Iceberg only exposes data on a snapshot commit (so its freshness is bounded by the
commit cadence -- disclose the trigger interval).

Two sink-native, Spark-free read paths (so the probe never contends with the engine
under test, which holds the node under service isolation):

  doris    Run the producer with PRODUCER_REALTIME=1 so each row's `emit_t` is the
           producer wall-clock at send and the sink stores MAX(emit_t) per window.
           Poll MAX(emit_t) via pymysql; when a newer value appears,
           freshness_ms = poll_wallclock - emit_t.

  iceberg  Poll the table's newest *.metadata.json on RustFS via boto3. When a new
           snapshot appears at observe-time, freshness_ms = observe_wallclock -
           previous_snapshot_commit_ms -- the wait an event produced just after the
           previous commit endured before this commit made it visible (~= the commit
           interval, the dominant lakehouse freshness term). Semantics differ from the
           Doris emit-based number by construction; disclosed in the thesis.

Run on stackie1 so the poll wall-clock and producer emit_t / commit clock are coherent.

  uv run python bench/freshness_probe.py --sink doris  --duration 300 --out fr.csv
  uv run python bench/freshness_probe.py --sink iceberg --engine spark --duration 300 --out fr.csv
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

DORIS_TABLE = "platform_cells_speed"
S3_ENDPOINT = "http://stackie1:9000"
S3_BUCKET = "stackie"
S3_KEY, S3_SECRET = "stackie", DORIS_PASS
ICEBERG_WAREHOUSE_PREFIX = "lakehouse/iceberg"


def pct(vals, p):
    if not vals:
        return float("nan")
    vals = sorted(vals)
    return vals[min(len(vals) - 1, int(p / 100.0 * len(vals)))]


# ── Doris: emit_t-based visibility ──────────────────────────────────────────────

def probe_doris(table, duration, poll_s, fp):
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)
    samples, last_emit = [], None
    t_end = time.time() + duration
    try:
        while time.time() < t_end:
            with conn.cursor() as c:
                # emit_t is DATETIME; UNIX_TIMESTAMP gives epoch back (session tz must
                # match the producer wall-clock; nodes are NTP-coherent -- disclose).
                c.execute(f"SELECT UNIX_TIMESTAMP(MAX(emit_t)) FROM {DORIS_DB}.{table}")
                v = c.fetchone()[0]
            now = time.time()
            cur = float(v) if v else None
            if cur is not None and (last_emit is None or cur > last_emit):
                fr_ms = (now - cur) * 1000.0
                if 0 <= fr_ms < 600000:
                    samples.append(fr_ms)
                    fp.write(f"{now:.3f},{cur:.3f},{fr_ms:.1f}\n"); fp.flush()
                last_emit = cur
            slp = poll_s - (time.time() - now)
            if slp > 0:
                time.sleep(slp)
    finally:
        conn.close()
    return samples


# ── Iceberg: snapshot-commit visibility (boto3, no Spark) ───────────────────────

def _s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=S3_ENDPOINT,
                        aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET,
                        config=Config(s3={"addressing_style": "path"}))


def probe_iceberg(engine, duration, poll_s, fp):
    tbl = "platform_cells_flink" if engine == "flink" else "platform_cells"
    prefix = f"{ICEBERG_WAREHOUSE_PREFIX}/ufms/{tbl}/metadata/"
    s3 = _s3_client()

    def latest_snapshot():
        """(snapshot_id, commit_ms) of the current table's last snapshot, or None."""
        newest, newest_t = None, None
        for page in s3.get_paginator("list_objects_v2").paginate(
                Bucket=S3_BUCKET, Prefix=prefix):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".metadata.json"):
                    if newest_t is None or obj["LastModified"] > newest_t:
                        newest, newest_t = obj["Key"], obj["LastModified"]
        if newest is None:
            return None
        meta = json.loads(s3.get_object(Bucket=S3_BUCKET, Key=newest)["Body"].read())
        snaps = meta.get("snapshots", [])
        if not snaps:
            return None
        s = snaps[-1]
        return s.get("snapshot-id"), float(s.get("timestamp-ms", 0)) / 1000.0

    samples = []
    prev_id, prev_commit = None, None
    t_end = time.time() + duration
    poll_s = max(0.5, poll_s)
    while time.time() < t_end:
        cur = latest_snapshot()
        now = time.time()
        if cur is not None:
            sid, commit = cur
            if prev_id is not None and sid != prev_id and prev_commit:
                fr_ms = (now - prev_commit) * 1000.0
                if 0 <= fr_ms < 600000:
                    samples.append(fr_ms)
                    fp.write(f"{now:.3f},{prev_commit:.3f},{fr_ms:.1f}\n"); fp.flush()
            prev_id, prev_commit = sid, commit
        slp = poll_s - (time.time() - now)
        if slp > 0:
            time.sleep(slp)
    return samples


def main():
    ap = argparse.ArgumentParser(description="end-to-end freshness probe (emit_t/snapshot -> visible)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=DORIS_TABLE, help="doris target table")
    ap.add_argument("--duration", type=float, default=300.0)
    ap.add_argument("--poll-ms", type=float, default=250.0)
    ap.add_argument("--out", required=True, help="per-sample CSV path")
    args = ap.parse_args()

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    poll_s = max(0.05, args.poll_ms / 1000.0)
    with out.open("w") as fp:
        fp.write("observe_unix,ref_unix,freshness_ms\n")
        if args.sink == "doris":
            samples = probe_doris(args.table, args.duration, poll_s, fp)
        else:
            samples = probe_iceberg(args.engine, args.duration, poll_s, fp)

    summary = out.with_suffix(out.suffix + ".summary")
    with summary.open("w") as fp:
        fp.write("n,freshness_p50_ms,freshness_p95_ms,freshness_p99_ms,freshness_mean_ms\n")
        if samples:
            mean = sum(samples) / len(samples)
            fp.write(f"{len(samples)},{pct(samples,50):.1f},{pct(samples,95):.1f},"
                     f"{pct(samples,99):.1f},{mean:.1f}\n")
        else:
            fp.write("0,NA,NA,NA,NA\n")
    print(f"[freshness] {args.sink}/{args.engine} n={len(samples)} "
          f"p50={pct(samples,50):.0f}ms p95={pct(samples,95):.0f}ms "
          f"p99={pct(samples,99):.0f}ms -> {summary}")


if __name__ == "__main__":
    main()
