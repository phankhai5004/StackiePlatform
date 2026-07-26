"""
Lambda batch layer — recompute. Reads the raw Parquet master dataset on RustFS
(written by engines/spark/land_raw.py), recomputes the per-cell event-time window
aggregate (the batch views), and writes them to Doris ufms.platform_cells_batch
via the native spark-doris-connector (policy: no HTTP Stream Load).

The Doris serving view ufms.platform_cells then treats these batch rows as
authoritative and serves the speed layer only for windows newer than the latest
recomputed window.

    spark-submit --master spark://stackie1:7077 \
        engines/spark/batch_recompute.py
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import (
    DORIS_FE, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS, WINDOW_SIZE_S,
)

S3_BUCKET = "stackie-thesis"
RAW_PATH = f"s3a://{S3_BUCKET}/lambda/raw"
H3_RES = 8


def build_spark(app_name: str):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.shuffle.partitions", "24")
        .getOrCreate()
    )


def run(window_s: int) -> None:
    spark = build_spark("lambda_batch_recompute")
    spark.sparkContext.setLogLevel("WARN")
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        if hasattr(_h3, "latlng_to_cell"):
            return _h3.latlng_to_cell(float(lat), float(lon), H3_RES)
        return _h3.geo_to_h3(float(lat), float(lon), H3_RES)
    h3_udf = F.udf(_h3_cell, StringType())

    df = (
        spark.read.parquet(RAW_PATH)
        .filter(F.col("vehicle").isNotNull())
        .filter((F.col("x").between(106.30, 107.05)) & (F.col("y").between(10.35, 11.20)))
        .withColumn("cell_id", h3_udf(F.col("y"), F.col("x")))
        # event-time tumbling window end = ceil(event_t / window) * window
        .withColumn("window_end",
                    (F.ceil(F.col("event_t") / F.lit(window_s)) * F.lit(window_s)).cast("long"))
    )

    agg = (
        df.groupBy("window_end", "cell_id")
        .agg(F.count("*").cast("bigint").alias("cnt"),
             F.countDistinct("vehicle").cast("int").alias("n_vehicles"),
             F.avg("speed").alias("avg_speed"))
        .withColumn("window_end", F.to_timestamp(F.col("window_end")))
        .withColumn("emit_t", F.current_timestamp())
        .withColumn("sink_t", F.current_timestamp())   # Doris V2 write needs all columns
        .select("window_end", "cell_id", "cnt", "n_vehicles", "avg_speed", "emit_t", "sink_t")
    )

    n = agg.count()
    print(f"[batch_recompute] computed {n} (window,cell) rows from {RAW_PATH}")
    (agg.write.format("doris")
        .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
        .option("doris.table.identifier", "ufms.platform_cells_batch")
        .option("user", DORIS_USER)
        .option("password", DORIS_PASS)
        .mode("append").save())
    print(f"[batch_recompute] wrote {n} rows -> ufms.platform_cells_batch")


def main():
    ap = argparse.ArgumentParser(description="RustFS master -> Doris batch views")
    ap.add_argument("--window-s", type=int, default=WINDOW_SIZE_S)
    args = ap.parse_args()
    run(args.window_s)


if __name__ == "__main__":
    main()
