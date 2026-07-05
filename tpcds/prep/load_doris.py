"""
Load TPC-DS .dat files into Doris via the spark-doris-connector (Spark DataFrame write,
NOT raw HTTP Stream Load) -- symmetric with tpcds/prep/load_iceberg.py and the platform
benchmark's Doris sink (engines/spark/lakehouse_sink.py _write_doris). Per the connector
docs (https://doris.apache.org/docs/3.x/ecosystem/spark-doris-connector) the write path is
df.write.format("doris") with doris.fenodes / doris.table.identifier / user / password.

The target DB + its 24 tables must already exist (apply tpcds/ddl/doris/schema.sql, or
tpcds/prep/gen_doris_schema.py for a codec-controlled db) before loading.

Run via spark-submit (the connector jar is pre-installed in /opt/spark/jars):
  PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python \
    spark-submit tpcds/prep/load_doris.py --sf 1 --db tpcds [--table TABLE] [--no-truncate]
"""
import sys, os, argparse, time
from pyspark.sql import SparkSession

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from load_iceberg import SCHEMAS            # reuse the per-table col-type DDL (single source of truth)

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..")))
try:
    from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_HTTP_PORT
except Exception:                            # fallback if the package isn't importable on the driver
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_HTTP_PORT = "stackie1", 9030, 8030
    DORIS_USER, DORIS_PASS = "root", "Stackie@DATN253"

DORIS_FE_HTTP = f"{DORIS_FE}:{DORIS_HTTP_PORT}"      # FE HTTP (stream-load) endpoint for the connector


def _mysql_exec(sql: str):
    """small pymysql helper on the FE MySQL port (9030) for TRUNCATE before a clean reload."""
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, connect_timeout=10)
    try:
        with conn.cursor() as c:
            c.execute(sql)
        conn.commit()
    finally:
        conn.close()


def load_table(spark, tname, dat_dir, db, do_truncate):
    if tname not in SCHEMAS:
        print(f"SKIP {tname}: no schema defined", flush=True)
        return
    dat_path = f"{dat_dir}/{tname}.dat"
    t0 = time.time()
    try:
        df = (spark.read.format("csv")
              .option("sep", "|")
              .option("nullValue", "")
              .option("dateFormat", "yyyy-MM-dd")
              .schema(SCHEMAS[tname])
              .load(dat_path))
        if do_truncate:
            # connector .mode("append") is additive; truncate first for an idempotent full
            # reload (matches load_iceberg's createOrReplace semantics).
            _mysql_exec(f"TRUNCATE TABLE {db}.{tname}")
        # spark-doris-connector write. json-by-line (not the default csv) so TPC-DS free-text
        # columns (i_item_desc, addresses) that may contain separators/quotes can't corrupt rows.
        (df.write.format("doris")
            .option("doris.fenodes", DORIS_FE_HTTP)
            .option("doris.table.identifier", f"{db}.{tname}")
            .option("user", DORIS_USER)
            .option("password", DORIS_PASS)
            .option("doris.sink.properties.format", "json")
            .option("doris.sink.properties.read_json_by_line", "true")
            .option("doris.sink.batch.size", "100000")
            .option("doris.sink.max-retries", "3")
            .mode("append").save())
        rows = _count(db, tname)
        print(f"OK {tname} rows={rows} t={time.time()-t0:.1f}s", flush=True)
    except Exception as e:
        print(f"ERR {tname}: {str(e)[:400]}", flush=True)


def _count(db, tname) -> int:
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, connect_timeout=10)
    try:
        with conn.cursor() as c:
            c.execute(f"SELECT COUNT(*) FROM {db}.{tname}")
            return int(c.fetchone()[0])
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser(description="load TPC-DS .dat into Doris via spark-doris-connector")
    ap.add_argument("--sf", type=int, default=1, help="scale factor (sets default db + dat-dir)")
    ap.add_argument("--db", default=None, help="target Doris DB (default tpcds for SF1, tpcds_sf<SF>)")
    ap.add_argument("--table", default=None)
    ap.add_argument("--dat-dir", default=None, help="default /tmp/tpcds_raw/sf<SF>_merged")
    ap.add_argument("--no-truncate", action="store_true", help="append without truncating first")
    args = ap.parse_args()
    db = args.db or ("tpcds" if args.sf == 1 else f"tpcds_sf{args.sf}")
    dat_dir = args.dat_dir or f"/tmp/tpcds_raw/sf{args.sf}_merged"

    spark = SparkSession.builder.appName(f"load_doris_tpcds_sf{args.sf}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    tables = [args.table] if args.table else list(SCHEMAS.keys())
    for t in tables:
        load_table(spark, t, dat_dir, db, do_truncate=not args.no_truncate)

    print(f"LOAD_DONE db={db}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
