"""
Lambda batch layer — ingestion. Kafka -> immutable raw Parquet on RustFS, the
append-only master dataset that engines/spark/batch_recompute.py reprocesses.

Lands to s3a://stackie-thesis/lambda/raw partitioned by event_date. Use --once (trigger
availableNow) for smoke / bounded backfill; omit it for a continuous landing
stream.

    spark-submit --master spark://stackie1:7077 \
        engines/spark/land_raw.py --once
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import KAFKA_BOOTSTRAP, KAFKA_TOPIC

S3_BUCKET = "stackie-thesis"
RAW_PATH = f"s3a://{S3_BUCKET}/lambda/raw"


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
        .config("spark.sql.shuffle.partitions", "12")
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        .getOrCreate()
    )


def run(topic: str, trigger_s: int, once: bool) -> None:
    spark = build_spark("lambda_land_raw")
    spark.sparkContext.setLogLevel("WARN")
    from pyspark.sql import functions as F

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest" if once else "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        raw.select(F.col("value").cast("string").alias("raw"))
        .select(F.from_json(
            F.col("raw"),
            schema="event_t LONG, x DOUBLE, y DOUBLE, vehicle STRING, "
                   "speed DOUBLE, emit_t DOUBLE").alias("d"))
        .select("d.*")
        .filter(F.col("vehicle").isNotNull())
        .withColumn("event_date", F.to_date(F.from_unixtime(F.col("event_t"))))
    )

    q = (parsed.writeStream.format("parquet")
         .option("path", RAW_PATH)
         .option("checkpointLocation", "/tmp/checkpoints/lambda_land_raw")
         .partitionBy("event_date"))
    q = q.trigger(availableNow=True) if once else q.trigger(processingTime=f"{trigger_s} seconds")
    query = q.start()
    print(f"[land_raw] -> {RAW_PATH} (once={once})")
    query.awaitTermination()
    print("[land_raw] done")


def main():
    ap = argparse.ArgumentParser(description="Kafka -> raw Parquet master on RustFS")
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--trigger-s", type=int, default=10)
    ap.add_argument("--once", action="store_true")
    args = ap.parse_args()
    run(args.topic, args.trigger_s, args.once)


if __name__ == "__main__":
    main()
