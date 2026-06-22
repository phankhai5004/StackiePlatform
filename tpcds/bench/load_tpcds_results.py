"""
Load TPC-DS per-engine result CSVs (tpcds/results/smoke_*.csv from smoke.py) into
ufms.tpcds_results via Doris Stream Load. One row per (run_id, engine, sf, query, rep);
tpcds/viz/viz_tpcds.py aggregates mean +/- sd per query.

    uv run python tpcds/bench/load_tpcds_results.py
"""
import csv
import glob
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))   # repo root -> stackie pkg
from stackie.common import stream_load

RESULTS = Path(__file__).parent.parent / "results"


def _na(v):
    return v is None or str(v).strip() in ("", "NA", "None", "nan")


def _int(v):
    return int(float(v)) if not _na(v) else None


def main():
    commit = (subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                             capture_output=True, text=True).stdout.strip() or "unknown")
    rows = []
    for f in sorted(glob.glob(str(RESULTS / "smoke_*.csv"))):
        with open(f) as fh:
            for r in csv.DictReader(fh):
                row = {
                    "run_id": r.get("run_id", ""),
                    "engine": r.get("engine", ""),
                    "sf": _int(r.get("sf", 1)) or 1,
                    "query_id": r.get("query", ""),
                    "rep": _int(r.get("rep", 1)) or 1,
                    "status": r.get("status", ""),
                    "elapsed_ms": _int(r.get("elapsed_ms")),
                    "row_count": _int(r.get("rows")),
                    "error": (r.get("error") or "")[:500],
                    "commit_hash": commit,
                }
                if row["run_id"] and row["query_id"]:
                    rows.append({k: v for k, v in row.items() if v is not None})

    if not rows:
        print(f"No tpcds/results/smoke_*.csv found under {RESULTS} -- nothing to load.")
        return
    print(f"Loading {len(rows)} rows into ufms.tpcds_results ...")
    ok = stream_load("tpcds_results", rows)
    print("OK" if ok else "FAILED")

    import pymysql
    conn = pymysql.connect(host="stackie1", port=9030, user="root",
                           password="Stackie@DATN253", database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    with conn.cursor() as c:
        c.execute("SELECT engine, sf, COUNT(*) n, SUM(CASE WHEN status='OK' THEN 1 ELSE 0 END) ok "
                  "FROM tpcds_results GROUP BY engine, sf ORDER BY engine, sf")
        for r in c.fetchall():
            print(f"  {r['engine']:14} sf{r['sf']} n={r['n']} ok={r['ok']}")
    conn.close()


if __name__ == "__main__":
    main()
