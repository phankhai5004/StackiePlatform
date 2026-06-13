"""
TPC-DS smoke runner — execute all common queries on all 3 engines.
Records results to tpcds/results/smoke_<run_id>.csv and Doris ufms.bench_results.

Usage:
  # Run all engines:
  spark-submit --master spark://stackie1:7077 ... smoke.py --run-id smoke_001

  # Run single engine for testing:
  python smoke.py --engine clickhouse --run-id smoke_001_ch

Engines: spark_iceberg | clickhouse | doris
"""
import argparse, os, sys, time, subprocess, re, csv
from datetime import datetime
from pathlib import Path

BASE = Path(__file__).parent.parent
QUERY_DIRS = {
    "spark_iceberg": BASE / "queries" / "spark_iceberg",
    "clickhouse": BASE / "queries" / "clickhouse",
    "doris": BASE / "queries" / "doris",
}
RESULTS_DIR = BASE / "results"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)

TIMEOUT_SEC = 300  # 5-minute timeout per query
CH_PORT = 9440
CH_HOST = "localhost"
DORIS_HOST = "stackie1"
DORIS_PORT = 9030
DORIS_USER = "root"
DORIS_PASS = "Stackie@DATN253"
DORIS_DB = "tpcds"

COMMON_QUERIES = None  # loaded from parity_report or derived from intersection


def get_common_queries():
    """Return sorted list of query stems common to all 3 engines."""
    sets = {}
    for eng, d in QUERY_DIRS.items():
        stems = set()
        for f in d.glob("*.sql"):
            stems.add(f.stem)  # e.g. "q10", "q10a"
        sets[eng] = stems
    common = sets["spark_iceberg"] & sets["clickhouse"] & sets["doris"]
    # Drop b-variants
    common = {q for q in common if not q.endswith('b')}
    return sorted(common, key=lambda x: (int(re.sub(r'\D','',x) or 0), x))


def run_spark(query_sql, spark):
    """Execute SQL on Spark Iceberg, return (rows, elapsed_ms)."""
    # Prefix table refs with iceberg.tpcds_sf1 if not already qualified
    sql = re.sub(
        r'(?i)\bFROM\s+(?!iceberg\.)(\w)',
        lambda m: m.group(0).replace(m.group(1), 'iceberg.tpcds_sf1.' + m.group(1)),
        query_sql
    )
    sql = re.sub(
        r'(?i)\bJOIN\s+(?!iceberg\.)(\w)',
        lambda m: m.group(0).replace(m.group(1), 'iceberg.tpcds_sf1.' + m.group(1)),
        sql
    )
    t0 = time.time()
    df = spark.sql(sql)
    rows = df.count()
    return rows, int((time.time() - t0) * 1000)


def run_clickhouse(query_sql):
    """Execute SQL on ClickHouse, return (rows, elapsed_ms) or raise."""
    t0 = time.time()
    result = subprocess.run(
        ["clickhouse-client", "--port", str(CH_PORT), "--host", CH_HOST,
         "--query", query_sql, "--time"],
        capture_output=True, text=True, timeout=TIMEOUT_SEC
    )
    elapsed = int((time.time() - t0) * 1000)
    if result.returncode != 0:
        raise RuntimeError(result.stderr[:300])
    lines = [l for l in result.stdout.strip().split('\n') if l]
    rows = len(lines)
    return rows, elapsed


def run_doris(query_sql):
    """Execute SQL on Doris via pymysql, return (rows, elapsed_ms) or raise."""
    import pymysql
    conn = pymysql.connect(host=DORIS_HOST, port=DORIS_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB,
                           connect_timeout=10, read_timeout=TIMEOUT_SEC)
    try:
        cur = conn.cursor()
        t0 = time.time()
        cur.execute(query_sql)
        rows_data = cur.fetchall()
        elapsed = int((time.time() - t0) * 1000)
        return len(rows_data), elapsed
    finally:
        conn.close()


def record_result(writer, run_id, engine, query, status, elapsed_ms, rows, error):
    ts = datetime.utcnow().isoformat()
    writer.writerow({
        "run_id": run_id, "engine": engine, "query": query,
        "status": status, "elapsed_ms": elapsed_ms,
        "rows": rows, "error": error[:200] if error else "",
        "ts": ts,
    })


def run_engine(engine, queries, run_id, spark=None):
    out_path = RESULTS_DIR / f"smoke_{run_id}_{engine}.csv"
    fieldnames = ["run_id","engine","query","status","elapsed_ms","rows","error","ts"]
    results = []
    with open(out_path, "w", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for q in queries:
            sql_path = QUERY_DIRS[engine] / f"{q}.sql"
            if not sql_path.exists():
                print(f"SKIP {engine}/{q}: file not found", flush=True)
                continue
            sql = sql_path.read_text()
            try:
                if engine == "spark_iceberg":
                    rows, elapsed = run_spark(sql, spark)
                elif engine == "clickhouse":
                    rows, elapsed = run_clickhouse(sql)
                else:
                    rows, elapsed = run_doris(sql)
                status = "OK"
                error = ""
                print(f"OK {engine}/{q} rows={rows} {elapsed}ms", flush=True)
            except Exception as e:
                rows, elapsed, status, error = 0, 0, "FAIL", str(e)
                print(f"FAIL {engine}/{q}: {error[:80]}", flush=True)
            record_result(writer, run_id, engine, q, status, elapsed, rows, error)
            results.append((q, status, elapsed))
    ok = sum(1 for _,s,_ in results if s == "OK")
    fail = len(results) - ok
    print(f"ENGINE_DONE {engine} ok={ok} fail={fail}", flush=True)
    return out_path


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--run-id", default="smoke_001")
    ap.add_argument("--engine", default="all", choices=["all","spark_iceberg","clickhouse","doris"])
    ap.add_argument("--queries", default=None, help="comma-sep query list, default=all common")
    args = ap.parse_args()

    queries = args.queries.split(",") if args.queries else get_common_queries()
    print(f"Running {len(queries)} queries, engine={args.engine}, run_id={args.run_id}", flush=True)

    engines = ["spark_iceberg","clickhouse","doris"] if args.engine == "all" else [args.engine]

    spark = None
    if "spark_iceberg" in engines:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName(f"tpcds_smoke_{args.run_id}").getOrCreate()
        spark.sparkContext.setLogLevel("ERROR")

    out_files = []
    for eng in engines:
        out = run_engine(eng, queries, args.run_id, spark=spark)
        out_files.append(out)

    if spark:
        spark.stop()

    print(f"SMOKE_DONE results={[str(f) for f in out_files]}", flush=True)


if __name__ == "__main__":
    main()
