#!/usr/bin/env python3
"""
Platform ingest sampler (Axis 1a/1b of docs/platform_benchmark_plan.md, and the
sampling backbone reused by bench/run_platform_fault.sh for Axis 4a).

Every --interval seconds it records, for the sink under test:
  * rows(t)     -- committed row count of the streaming sink
  * lag         -- Kafka consumer-group backlog (records), when a group is given
  * vis_age_s   -- age of the newest visible commit (doris: now - MAX(emit_t) read at ms;
                   iceberg: now - current snapshot's timestamp-ms). Both are "how stale is
                   the newest visible data"; they differ by at most one batch span, and the
                   fault metrics subtract the pre-fault baseline so the offset cancels.
  * commit_id   -- opaque marker of the newest commit (doris: the MAX(emit_t) value;
                   iceberg: the snapshot id). A change = the commit path produced a commit.

and at the end derives:
  * write_rps      = (rows(t_last) - rows(t_first)) / (t_last - t_first)   [rows/s]
  * lag_records    = mean backlog;  peak_lag_records = max backlog
  * tput_drop_pct / recovery_s when --fault-at is given (fault-recovery mode)
  * max_freshness_spike_ms = max post-fault vis_age minus the median pre-fault vis_age
  * commit_stall_s         = longest post-fault wall-clock gap between commits
                             (commit_id changes), the Axis-4a commit-path-frozen metric

Counting is sink-native and needs NO Spark in the loop:
  * doris   -> pymysql SELECT COUNT(*) / MAX(emit_t) on the target table (MySQL 9030)
  * iceberg -> the latest snapshot's `total-records` / id / timestamp-ms parsed straight
               from the table's newest *.metadata.json on RustFS via boto3 (cheap, no job)

Outputs two files next to --out:
  <out>            timeseries CSV: t_unix,elapsed_s,rows,lag,vis_age_s,commit_id
  <out>.summary    one-line CSV: write_rps,lag_records,peak_lag_records,
                                 tput_drop_pct,recovery_s,rows_first,rows_last,
                                 max_freshness_spike_ms,commit_stall_s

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
S3_BUCKET = "stackie-thesis"
S3_KEY, S3_SECRET = "rustfsadmin", "1234abcd"
# warehouse root from cluster/install_gravitino.sh: s3://stackie-thesis/lakehouse/iceberg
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


def doris_probe(table: str):
    """(rows, vis_age_s, commit_id) in one connection. vis_age from MAX(emit_t) at ms
    precision (emit_t is datetime(3), DDL-parity 2026-07-08); tables without emit_t or
    with no rows yield vis_age -1. commit_id = the raw MAX(emit_t) value: under a live
    producer every committed batch advances it, so a change marks a load transaction."""
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute(f"SELECT COUNT(*) FROM {DORIS_DB}.{table}")
            n = int(c.fetchone()[0])
            vis, marker = -1.0, ""
            try:
                c.execute(f"SELECT FLOOR(UNIX_TIMESTAMP(MAX(emit_t)))"
                          f" + MICROSECOND(MAX(emit_t))/1000000.0 FROM {DORIS_DB}.{table}")
                v = c.fetchone()[0]
                if v is not None:
                    vis = max(0.0, time.time() - float(v))
                    marker = str(v)
            except Exception:
                pass
        db.close()
        return n, vis, marker
    except Exception as e:
        print(f"[sampler] doris probe error: {str(e)[:120]}", file=sys.stderr)
        return -1, -1.0, ""


def _s3_client():
    import boto3
    from botocore.client import Config
    return boto3.client("s3", endpoint_url=S3_ENDPOINT,
                        aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET,
                        config=Config(s3={"addressing_style": "path"}))


ICEBERG_REST = "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables"


def iceberg_table_name(engine: str, table: str = "") -> str:
    if table:
        return table
    return "platform_cells_flink" if engine == "flink" else "platform_cells"


def _meta_uri_to_bucket_key(uri: str):
    rest = uri.split("://", 1)[1]
    bucket, key = rest.split("/", 1)
    return bucket, key


def iceberg_count(engine: str, table: str = "") -> int:
    """total-records of the current snapshot, resolved WITHOUT listing the metadata/
    prefix: the Gravitino REST catalog returns the current metadata.json location, whose
    last snapshot summary carries total-records. Listing-free so it works on a bloated
    table (RustFS list_objects_v2 times out there); no Spark.

    Retries transient failures before giving up: a fault (broker / worker kill, netem)
    makes the REST/GetObject call flaky, and a single -1 would drop the sample and corrupt
    the recovery derivation. The caller also carries forward the last good value, so a hard
    failure reads as a flat count (rate 0), not a gap."""
    n, _vis, _marker = iceberg_probe(engine, table)
    return n


def iceberg_probe(engine: str, table: str = ""):
    """(rows, vis_age_s, commit_id) from the current metadata.json (one REST + one
    GetObject; same fetch that iceberg_count always did). vis_age = now - the current
    snapshot's timestamp-ms (commit age); commit_id = the snapshot id."""
    import requests
    tbl = iceberg_table_name(engine, table)
    for attempt in range(3):
        try:
            j = requests.get(f"{ICEBERG_REST}/{tbl}",
                             headers={"Accept": "application/json"}, timeout=30).json()
            meta_loc = j.get("metadata-location") or j.get("metadata", {}).get("metadata-location")
            if not meta_loc:
                return 0, -1.0, ""
            bucket, key = _meta_uri_to_bucket_key(meta_loc)
            s3 = _s3_client()
            meta = json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read())
            snaps = meta.get("snapshots", [])
            if not snaps:
                return 0, -1.0, ""
            cur_id = meta.get("current-snapshot-id")
            cur = next((s for s in snaps if s.get("snapshot-id") == cur_id), snaps[-1])
            n = int(cur.get("summary", {}).get("total-records", 0))
            ts_ms = cur.get("timestamp-ms")
            vis = max(0.0, time.time() - ts_ms / 1000.0) if ts_ms else -1.0
            return n, vis, str(cur.get("snapshot-id", ""))
        except Exception as e:
            if attempt == 2:
                print(f"[sampler] iceberg probe error: {str(e)[:120]}", file=sys.stderr)
                return -1, -1.0, ""
            time.sleep(0.5)
    return -1, -1.0, ""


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
        return lambda: doris_count(table or DORIS_TABLE)
    if sink == "iceberg":
        return lambda: iceberg_count(engine, table)          # "" -> engine default
    raise ValueError(sink)


def prober_for(sink: str, engine: str, table: str):
    """(rows, vis_age_s, commit_id) probe -- the fault-mode superset of counter_for."""
    if sink == "doris":
        return lambda: doris_probe(table or DORIS_TABLE)
    if sink == "iceberg":
        return lambda: iceberg_probe(engine, table)
    raise ValueError(sink)


def _smooth_rate(series, j, win):
    """slope of the committed count over the trailing `win` seconds ending at sample j,
    so a single 2 s gap between bursty commits (spark trigger / flink window cadence) no
    longer reads as a 0-rate interval. None until a full window of history exists."""
    tj = series[j][0]
    i = j
    while i > 0 and tj - series[i - 1][0] < win:
        i -= 1
    dt = tj - series[i][0]
    if dt <= 0:
        return None
    return max(0.0, (series[j][2] - series[i][2]) / dt)


def derive_summary(samples, fault_at, baseline_window_s, smooth_window_s):
    """Derive write_rps / lag / fault-recovery metrics from (t,elapsed,rows,lag[,vis,cid])
    samples. Pure function so bench/replay tooling can re-derive from a saved sampler.csv.
    4-tuple samples (pre-probe CSVs) still work; the probe metrics then come out blank.

    Carries forward the last good count over any -1 read (transient RustFS / Doris
    failure): a flat count reads as rate 0 (the truth during an outage) and keeps the
    sample in the series instead of dropping it."""
    _pad = (-1.0, "")
    samples = [tuple(s)[:6] + _pad[len(s) - 4:] for s in samples]
    carried = []  # (t_unix, elapsed, rows)
    last = None
    for t, el, rows, _lag, _vis, _cid in samples:
        if rows >= 0:
            last = rows
        if last is not None:
            carried.append((t, el, last))

    write_rps = 0.0
    if len(carried) >= 2 and carried[-1][0] > carried[0][0]:
        write_rps = max(0.0, (carried[-1][2] - carried[0][2]) /
                        (carried[-1][0] - carried[0][0]))
    lags = [s[3] for s in samples if s[3] >= 0]
    lag_mean = sum(lags) / len(lags) if lags else -1
    lag_peak = max(lags) if lags else -1

    tput_drop_pct, recovery_s = "", ""
    if fault_at > 0 and len(carried) >= 4:
        pre = [s for s in carried if s[1] < fault_at]
        post = [s for s in carried if s[1] >= fault_at]
        base_seg = [s for s in pre if s[1] >= fault_at - baseline_window_s] or pre
        base = 0.0
        if len(base_seg) >= 2 and base_seg[-1][0] > base_seg[0][0]:
            base = max(0.0, (base_seg[-1][2] - base_seg[0][2]) /
                       (base_seg[-1][0] - base_seg[0][0]))
        # flat pre-fault count (e.g. flink's first commit lands only after warm-up): fall
        # back to the overall write_rps so the row still yields real metrics instead of
        # being silently zeroed and dropped downstream.
        if base <= 0:
            base = write_rps
        # post-fault smoothed rate; recovery = first time it returns to >= 90% of baseline
        # and stays there for two consecutive samples. The min-rate (drop) scan stops at
        # the recovery point: tput_drop_pct is the dip of THE fault window, not of later
        # commit gaps or the bounded producer's drain tail (which read as 0-rate).
        min_rate = base
        recov_elapsed = None
        ok_streak = 0
        for j in range(len(post)):
            r = _smooth_rate(post, j, smooth_window_s)
            if r is None:
                continue
            if recov_elapsed is None:
                min_rate = min(min_rate, r)
            if base > 0 and r >= 0.9 * base:
                ok_streak += 1
                if ok_streak >= 2 and recov_elapsed is None:
                    recov_elapsed = post[j][1] - fault_at
            else:
                ok_streak = 0
        if base > 0:
            tput_drop_pct = round(100.0 * (1 - min_rate / base), 1)
        recovery_s = round(recov_elapsed, 1) if recov_elapsed is not None else ""

    # ── probe metrics (fault mode only): freshness spike + commit-path stall ────
    freshness_spike_ms, commit_stall_s = "", ""
    if fault_at > 0:
        pre_vis = [s[4] for s in samples if s[1] < fault_at and s[4] >= 0]
        post_vis = [s[4] for s in samples if s[1] >= fault_at and s[4] >= 0]
        if pre_vis and post_vis:
            base_vis = sorted(pre_vis)[len(pre_vis) // 2]      # median steady-state age
            freshness_spike_ms = round(max(0.0, (max(post_vis) - base_vis) * 1000.0), 1)
        # commit stall: longest wall-clock gap between commit_id changes after the
        # fault. The gap clock starts at the injection instant and, if no further
        # commit ever lands, runs to the last sample (a fully frozen commit path).
        post = [s for s in samples if s[1] >= fault_at]
        if len(post) >= 2:
            last_commit_t = None
            prev_cid = next((s[5] for s in reversed(samples)
                             if s[1] < fault_at and s[5]), "")
            fault_t = post[0][0] - (post[0][1] - fault_at)     # wall-clock of injection
            last_commit_t = fault_t
            max_gap = 0.0
            for s in post:
                if s[5] and s[5] != prev_cid:
                    max_gap = max(max_gap, s[0] - last_commit_t)
                    last_commit_t = s[0]
                    prev_cid = s[5]
            max_gap = max(max_gap, post[-1][0] - last_commit_t)
            commit_stall_s = round(max_gap, 1)

    return {
        "write_rps": write_rps, "lag_mean": lag_mean, "lag_peak": lag_peak,
        "tput_drop_pct": tput_drop_pct, "recovery_s": recovery_s,
        "rows_first": carried[0][2] if carried else -1,
        "rows_last": carried[-1][2] if carried else -1,
        "max_freshness_spike_ms": freshness_spike_ms, "commit_stall_s": commit_stall_s,
    }


def main():
    ap = argparse.ArgumentParser(description="platform ingest sampler (write_rps + lag)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default="", help="target table override "
                    "(doris default platform_cells_speed; iceberg default platform_cells{,_flink})")
    ap.add_argument("--group", default="", help="kafka consumer group (Flink); blank = no lag")
    ap.add_argument("--bootstrap", default=KAFKA_BOOTSTRAP)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--duration", type=float, default=300.0)
    ap.add_argument("--fault-at", type=float, default=0.0,
                    help="elapsed s at which a fault is injected (enables recovery metrics)")
    ap.add_argument("--baseline-window-s", type=float, default=30.0,
                    help="pre-fault window used as the throughput baseline")
    ap.add_argument("--smooth-window-s", type=float, default=30.0,
                    help="window over which the committed-row rate is smoothed; must span "
                         ">= one sink commit cadence (spark trigger / flink window, ~10-30s) "
                         "so bursty per-commit jumps don't read as a 0-rate interval")
    ap.add_argument("--out", required=True, help="timeseries CSV path")
    args = ap.parse_args()

    probe = prober_for(args.sink, args.engine, args.table)
    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)

    samples = []  # (t_unix, elapsed, rows, lag, vis_age_s, commit_id)
    t0 = time.time()
    end = t0 + args.duration
    with out.open("w") as fp:
        fp.write("t_unix,elapsed_s,rows,lag,vis_age_s,commit_id\n")
        while time.time() < end:
            t = time.time()
            rows, vis, cid = probe()
            lag = kafka_lag(args.group, args.bootstrap)
            samples.append((t, t - t0, rows, lag, vis, cid))
            fp.write(f"{t:.3f},{t-t0:.1f},{rows},{lag},{vis:.3f},{cid}\n")
            fp.flush()
            sleep = args.interval - (time.time() - t)
            if sleep > 0:
                time.sleep(sleep)

    # ── derive summary ──────────────────────────────────────────────────────────
    m = derive_summary(samples, args.fault_at, args.baseline_window_s, args.smooth_window_s)

    summary = out.with_suffix(out.suffix + ".summary")
    with summary.open("w") as fp:
        fp.write("write_rps,lag_records,peak_lag_records,tput_drop_pct,recovery_s,"
                 "rows_first,rows_last,max_freshness_spike_ms,commit_stall_s\n")
        fp.write(f"{m['write_rps']:.1f},{m['lag_mean']},{m['lag_peak']},"
                 f"{m['tput_drop_pct']},{m['recovery_s']},{m['rows_first']},{m['rows_last']},"
                 f"{m['max_freshness_spike_ms']},{m['commit_stall_s']}\n")
    print(f"[sampler] {args.sink}/{args.engine} write_rps={m['write_rps']:.0f} "
          f"lag_mean={m['lag_mean']} lag_peak={m['lag_peak']} "
          f"drop={m['tput_drop_pct']} recovery_s={m['recovery_s']} "
          f"fresh_spike={m['max_freshness_spike_ms']} stall={m['commit_stall_s']} -> {summary}")


if __name__ == "__main__":
    main()
