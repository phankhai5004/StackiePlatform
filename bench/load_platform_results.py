#!/usr/bin/env python3
"""
Load the platform-benchmark per-run CSVs into ufms.platform_results.

Reads every results/platform/<run_id>/summary.csv produced by run_platform.sh
(ingest / footprint / query phases) and run_platform_fault.sh (Axis 4a), plus any
results/platform/<run_id>/schema.csv produced by a standalone schema_evolution.py
run. Each CSV row is mapped onto the platform_results columns it fills (the rest stay
NULL) and bulk-inserted via stream_load() -- the same path as load_infra_results.py.

Per-rep rows are kept as-is (one platform_results row per run_id); aggregation to
mean +/- sd per cell happens in bench/viz_platform.py (matching bench_results/viz_thesis).
Query-phase summaries hold one row per Q1/Q2/Q3, so their run_id is suffixed with the
query id to stay unique under the UNIQUE KEY(run_id).

  uv run python bench/load_platform_results.py
"""
import csv
import glob
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import stream_load

RESULTS = Path(__file__).parent.parent / "results" / "platform"
# Reps stamped INVALID:* by the harness gate are skipped by default. Set
# KEEP_INVALID=1 to load them anyway (audit / before-after comparison).
KEEP_INVALID = os.environ.get("KEEP_INVALID") == "1"

# columns that exist in ufms.platform_results (doris/create_tables.sql)
STR_COLS = {"run_id", "arch", "sink", "engine", "codec", "fault", "schema_mode",
            "slice", "dataset", "query_id", "commit_hash", "notes"}
INT_COLS = {"rate_rps", "reps", "lag_records", "peak_lag_records", "rows_ingested",
            "net_delay_ms", "seed", "old_snapshot_readable",
            "snapshots", "snapshots_maintained",
            "passes", "expected", "committed_delta",
            "missing_rows", "duplicate_rows", "exactly_once"}
FLOAT_COLS = {"write_rps", "freshness_p50_ms", "freshness_p95_ms", "freshness_p99_ms",
              "query_p50_ms", "query_p95_ms", "query_p99_ms", "query_mean_ms",
              "query_delta_uw_ms", "footprint_gib", "compression_ratio",
              "bytes_per_row", "meta_overhead_pct", "recovery_s", "tput_drop_pct",
              "max_latency_spike_ms", "max_freshness_spike_ms", "commit_stall_s",
              "net_loss_pct", "net_p50_ms", "net_p95_ms",
              "net_p99_ms", "schema_change_ms", "reader_downtime_s",
              "footprint_gib_maintained", "compression_ratio_maintained",
              "meta_overhead_pct_maintained"}
VALID = STR_COLS | INT_COLS | FLOAT_COLS


def _na(v) -> bool:
    return v is None or str(v).strip() in ("", "NA", "nan", "None")


def coerce(col, val):
    if _na(val):
        return None
    if col in STR_COLS:
        return str(val)
    try:
        return int(float(val)) if col in INT_COLS else float(val)
    except ValueError:
        return None


def row_from(d: dict, run_id: str) -> dict:
    out = {}
    for k, v in d.items():
        k = k.strip()
        if k in VALID:
            cv = coerce(k, v)
            if cv is not None:
                out[k] = cv
    out["run_id"] = run_id
    # arch fallback from sink
    if "arch" not in out and out.get("sink") in ("doris", "iceberg"):
        out["arch"] = "lambda" if out["sink"] == "doris" else "lakehouse"
    # dataset dim: raw pass-through runs (rawplat_/rawstatic_/rawfp_/rawscale_...)
    # vs the windowed-aggregate runs (plat_/shared_/schemaevo_...)
    out.setdefault("dataset", "raw" if run_id.startswith("raw") else "aggregated")
    return out


def load_summary(path: Path, rows: list):
    with path.open() as fp:
        recs = list(csv.DictReader(fp))
    base = path.parent.name                      # run_id from the directory
    for r in recs:
        rid = r.get("run_id", base) or base
        # Repetitions the harness marked INVALID (a stalled sink under transient cluster
        # contention) must never reach the aggregate -- averaging them in is what produced
        # the contaminated bd Axis-1 means. They stay on disk for the audit trail.
        if not KEEP_INVALID and str(r.get("notes", "")).startswith("INVALID:"):
            print(f"  skip {rid}: {r['notes']}")
            continue
        if r.get("query_id"):                    # query phase: 1 row per query id
            rid = f"{rid}_{r['query_id']}"
        row = row_from(r, rid)
        if {"sink", "engine"} <= row.keys():     # require the minimum dims
            rows.append(row)


def load_schema(path: Path, rows: list, run_id: str = ""):
    """schema_evolution.py --out: sink,engine,schema_change_ms,reader_downtime_s,old_snapshot_readable.

    run_id defaults to the parent dir name (results/platform/<run_id>/schema.csv); for the
    standalone results/schema_evo/*.csv files pass the file stem so the two legs don't
    collide on one run_id. Each row is further suffixed with sink+engine to stay unique
    under platform_results' UNIQUE KEY(run_id)."""
    with path.open() as fp:
        recs = list(csv.DictReader(fp))
    base = run_id or path.parent.name
    for r in recs:
        r.setdefault("schema_mode", "add-col")
        r.setdefault("phase", "schema")
        rid = f"{base}_{r.get('sink','')}_{r.get('engine','')}".rstrip("_")
        row = row_from(r, rid)
        if {"sink", "engine"} <= row.keys():
            rows.append(row)


def main():
    rows = []
    for f in sorted(glob.glob(str(RESULTS / "*" / "summary.csv"))):
        load_summary(Path(f), rows)
    for f in sorted(glob.glob(str(RESULTS / "*" / "schema.csv"))):
        load_schema(Path(f), rows)
    # standalone schema-evolution CSVs kept outside results/platform/ (Axis 4b)
    schema_evo = RESULTS.parent / "schema_evo"
    for f in sorted(glob.glob(str(schema_evo / "*.csv"))):
        load_schema(Path(f), rows, run_id=f"schemaevo_{Path(f).stem}")

    if not rows:
        print(f"No per-run CSVs under {RESULTS}/*/ -- nothing to load.")
        return
    print(f"Loading {len(rows)} rows into ufms.platform_results ...")
    ok = stream_load("platform_results", rows)
    print("OK" if ok else "FAILED")

    # verify
    import pymysql
    from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB,
                           cursorclass=pymysql.cursors.DictCursor)
    with conn.cursor() as c:
        c.execute("SELECT arch, sink, engine, COUNT(*) n FROM platform_results "
                  "GROUP BY arch, sink, engine ORDER BY arch, sink, engine")
        for r in c.fetchall():
            print(f"  {r['arch']:10} {r['sink']:8} {r['engine']:6} n={r['n']}")
    conn.close()


if __name__ == "__main__":
    main()
