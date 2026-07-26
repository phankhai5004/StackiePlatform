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

  iceberg  Same emit_t -> visible semantics as Doris (fair comparison). Resolve the
           table's CURRENT metadata.json from the Gravitino REST catalog (listing-free,
           so it works even on a bloated table), then read MAX(emit_t) of the live
           snapshot with DuckDB's iceberg_scan (pushed down to Parquet column stats, no
           full data scan). When MAX(emit_t) advances, freshness_ms = poll_wallclock -
           emit_t -- identical construction to the Doris probe. (The earlier version
           measured only the inter-commit interval, which omits the kafka+window+
           processing wait and made the lakehouse look unfairly fresher than the
           warehouse.)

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
S3_BUCKET = "stackie-thesis"
S3_KEY, S3_SECRET = "rustfsadmin", "1234abcd"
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
                # emit_t is DATETIME(3) (DDL-parity 2026-07-08): UNIX_TIMESTAMP alone
                # floors to whole seconds, which quantized doris freshness while iceberg
                # was read at ms -- add the sub-second part back explicitly. Session tz
                # must match the producer wall-clock; nodes are NTP-coherent -- disclose.
                c.execute(f"SELECT FLOOR(UNIX_TIMESTAMP(MAX(emit_t)))"
                          f" + MICROSECOND(MAX(emit_t)) / 1000000.0"
                          f" FROM {DORIS_DB}.{table}")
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


# ── Iceberg: emit_t -> visible (DuckDB + REST catalog, no Spark, listing-free) ──

ICEBERG_REST = "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables"


def _duckdb_con():
    import duckdb
    con = duckdb.connect()
    for ext in ("httpfs", "iceberg"):
        con.execute(f"INSTALL {ext}; LOAD {ext};")
    con.execute(
        "SET s3_endpoint='stackie1:9000'; SET s3_use_ssl=false; SET s3_url_style='path';"
        f"SET s3_access_key_id='{S3_KEY}'; SET s3_secret_access_key='{S3_SECRET}';")
    return con


def _iceberg_table(engine, table):
    if table:
        return table
    return "platform_cells_flink" if engine == "flink" else "platform_cells"


def probe_iceberg(engine, duration, poll_s, fp, table=None):
    """emit_t -> visible freshness, same construction as probe_doris.

    Current metadata.json comes from the REST catalog (no S3 listing); MAX(emit_t) of the
    live snapshot is read with DuckDB (Parquet stats push-down, so it stays cheap even as
    the table grows during a run)."""
    import requests
    tbl = _iceberg_table(engine, table)
    rest_url = f"{ICEBERG_REST}/{tbl}"
    con = _duckdb_con()

    def max_emit():
        """epoch-seconds of MAX(emit_t) across the table's data files, or None.

        Reads the Parquet data files directly (read_parquet over the table's data/ prefix)
        rather than iceberg_scan: DuckDB's iceberg reader returns 0 rows for Flink-written
        commits (works for Spark but not Flink), whereas read_parquet reads both. The data
        prefix comes from the current metadata-location (from the REST catalog, listing-
        free). On a fresh per-run table the data/ glob is small, and max(emit_t) is pushed
        down to Parquet column stats (~0.3s)."""
        try:
            j = requests.get(rest_url, headers={"Accept": "application/json"}, timeout=10).json()
            meta_loc = j.get("metadata-location") or j.get("metadata", {}).get("metadata-location")
            if not meta_loc:
                return None
            base = meta_loc.rsplit("/metadata/", 1)[0]      # s3://.../<table>
            glob = f"{base}/data/**/*.parquet"
            row = con.execute(
                f"SELECT max(epoch_ms(emit_t)) FROM read_parquet('{glob}')").fetchone()
            return (row[0] / 1000.0) if row and row[0] else None
        except Exception:
            return None

    samples, last_emit = [], None
    t_end = time.time() + duration
    poll_s = max(0.5, poll_s)
    while time.time() < t_end:
        cur = max_emit()
        now = time.time()
        if cur is not None and (last_emit is None or cur > last_emit):
            fr_ms = (now - cur) * 1000.0
            if 0 <= fr_ms < 600000:
                samples.append(fr_ms)
                fp.write(f"{now:.3f},{cur:.3f},{fr_ms:.1f}\n"); fp.flush()
            last_emit = cur
        slp = poll_s - (time.time() - now)
        if slp > 0:
            time.sleep(slp)
    return samples


def main():
    ap = argparse.ArgumentParser(description="end-to-end freshness probe (emit_t/snapshot -> visible)")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default="",
                    help="target table override; doris default platform_cells_speed, "
                         "iceberg default platform_cells{,_flink}")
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
            samples = probe_doris(args.table or DORIS_TABLE, args.duration, poll_s, fp)
        else:
            samples = probe_iceberg(args.engine, args.duration, poll_s, fp, args.table or None)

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
