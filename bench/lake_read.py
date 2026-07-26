"""
Read back a platform sink table and print a row count (and optionally the latest
window). Used by bench/smoke_platform.py to verify writes landed and are readable,
and reusable for the query-latency / footprint axes.

    spark-submit --master spark://stackie1:7077 bench/lake_read.py --sink iceberg
    -> prints: COUNT=<n>

Catalog/jar config comes from /opt/spark/conf/spark-defaults.conf (staged by
cluster/stage_lakehouse.sh).
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import DORIS_FE, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS

S3_BUCKET = "stackie-thesis"
LAKE = f"s3a://{S3_BUCKET}/lakehouse"
ICEBERG_TABLE = "iceberg.ufms.platform_cells_spark"
DORIS_TABLE = "ufms.platform_cells_speed"


def build_spark(app):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    return (SparkSession.builder.appName(app)
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.pyspark.python", sys.executable)
            .getOrCreate())


def read_df(spark, sink, engine="spark", table=None):
    # Spark and Flink write separate per-engine Iceberg tables (_spark / _flink) so their
    # column types do not collide; doris is shared.
    sfx = "_flink" if engine == "flink" else "_spark"
    if sink == "doris":
        return (spark.read.format("doris")
                .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
                .option("doris.table.identifier", table or DORIS_TABLE)
                .option("user", DORIS_USER).option("password", DORIS_PASS).load())
    if sink == "iceberg":
        return spark.table(table or f"iceberg.ufms.platform_cells{sfx}")
    raise ValueError(sink)


def main():
    ap = argparse.ArgumentParser(description="count/read a platform sink table")
    ap.add_argument("--sink", required=True, choices=["doris", "iceberg"])
    ap.add_argument("--engine", default="spark", choices=["spark", "flink"])
    ap.add_argument("--table", default=None, help="override table id (doris/iceberg)")
    args = ap.parse_args()
    spark = build_spark(f"lake_read_{args.sink}")
    spark.sparkContext.setLogLevel("ERROR")
    try:
        n = read_df(spark, args.sink, args.engine, args.table).count()
        print(f"COUNT={n}")
    except Exception as e:
        print(f"COUNT=-1 ERROR={str(e)[:300]}")
        spark.stop()
        sys.exit(2)
    spark.stop()


if __name__ == "__main__":
    main()
