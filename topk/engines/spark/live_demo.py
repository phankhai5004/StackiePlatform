"""
Real-time demo pipeline: Kafka -> Spark Structured Streaming -> Doris.

Unlike engines/spark/topk.py (event-time windows closed on a watermark, for the
benchmark), this job is wall-clock / processing-time oriented so Grafana always
shows fresh data. Each micro-batch (trigger = --trigger-s, default 5 s) is
treated as one live window:

  * aggregate the batch's events by H3 res-8 cell -> cnt, distinct vehicles,
    avg speed; Stream Load into ufms.live_cells tagged ts = now.
  * one summary row per batch into ufms.live_metrics (throughput, active
    vehicles, ingest lag from producer emit_t, busiest cell).

Grafana (5 s auto-refresh) then queries the latest ts for a geomap + time-series.

Run the producer with PRODUCER_REALTIME=1 so event_t = wall-clock:

    PRODUCER_REALTIME=1 uv run python engines/producer/producer.py \
        --csv-dir data/medium --rate-rps 3000

    spark-submit --master spark://stackie1:7077 \
        --conf spark.sql.shuffle.partitions=12 \
        engines/spark/live_demo.py --trigger-s 5
"""
import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import KAFKA_BOOTSTRAP, KAFKA_TOPIC, write_doris_df

H3_RES = 8


def build_spark(app_name: str):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass  # running under spark-submit: pyspark already on path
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


def run(topic: str, trigger_s: int, checkpoint_dir: str) -> None:
    spark = build_spark("live_demo_kafka_doris")
    spark.sparkContext.setLogLevel("WARN")
    # `stackie` is editable-installed in the shared venv on every worker (uv sync).

    from pyspark.sql import functions as F
    from pyspark.sql.types import (StringType, StructType, StructField,
                                   DoubleType, LongType, IntegerType)

    live_cells_schema = StructType([
        StructField("ts", StringType()), StructField("cell_id", StringType()),
        StructField("lat", DoubleType()), StructField("lon", DoubleType()),
        StructField("cnt", LongType()), StructField("n_vehicles", IntegerType()),
        StructField("avg_speed", DoubleType()),
    ])
    live_metrics_schema = StructType([
        StructField("ts", StringType()), StructField("events", LongType()),
        StructField("active_vehicles", IntegerType()), StructField("avg_speed", DoubleType()),
        StructField("ingest_lag_ms", DoubleType()), StructField("top_cell", StringType()),
        StructField("top_lat", DoubleType()), StructField("top_lon", DoubleType()),
        StructField("top_cnt", LongType()),
    ])

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        if hasattr(_h3, "latlng_to_cell"):
            return _h3.latlng_to_cell(float(lat), float(lon), H3_RES)
        return _h3.geo_to_h3(float(lat), float(lon), H3_RES)

    h3_udf = F.udf(_h3_cell, StringType())

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", "live-demo-spark")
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
        # HCMC bbox filter (drop national-scale GPS outliers)
        .filter((F.col("x").between(106.30, 107.05)) & (F.col("y").between(10.35, 11.20)))
        .withColumn("cell_id", h3_udf(F.col("y"), F.col("x")))
    )

    def process_batch(batch_df, epoch_id):
        ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        now_ms = time.time() * 1000.0

        agg = (
            batch_df.groupBy("cell_id")
            .agg(F.count("*").alias("cnt"),
                 F.countDistinct("vehicle").alias("n_vehicles"),
                 F.avg("speed").alias("avg_speed"),
                 F.avg("y").alias("lat"), F.avg("x").alias("lon"),
                 F.max("emit_t").alias("max_emit"))
            .collect()
        )
        if not agg:
            return

        cell_rows = [{
            "ts": ts, "cell_id": r["cell_id"],
            "lat": round(float(r["lat"]), 6), "lon": round(float(r["lon"]), 6),
            "cnt": int(r["cnt"]), "n_vehicles": int(r["n_vehicles"]),
            "avg_speed": round(float(r["avg_speed"] or 0), 2),
        } for r in agg]
        # coalesce(1): a batch is a few hundred cells, but createDataFrame spreads it
        # over defaultParallelism (24 on bd) and the connector then opens one Stream
        # Load per partition at ~1 s each -> 20 s+ per batch against a 5 s trigger.
        cdf = (spark.createDataFrame(cell_rows, live_cells_schema)
               .withColumn("ts", F.to_timestamp("ts")).coalesce(1))
        write_doris_df(cdf, "live_cells")

        total = sum(r["cnt"] for r in cell_rows)
        veh = sum(r["n_vehicles"] for r in cell_rows)
        max_emit = max((float(r["max_emit"] or 0) for r in agg), default=0.0)
        lag_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit > 0 else None
        top = max(agg, key=lambda r: r["cnt"])
        avg_speed = round(sum(r["avg_speed"] * r["cnt"] for r in cell_rows) / total, 2) if total else 0

        mdf = spark.createDataFrame([{
            "ts": ts, "events": int(total), "active_vehicles": int(veh),
            "avg_speed": avg_speed, "ingest_lag_ms": lag_ms,
            "top_cell": top["cell_id"], "top_lat": round(float(top["lat"]), 6),
            "top_lon": round(float(top["lon"]), 6), "top_cnt": int(top["cnt"]),
        }], live_metrics_schema).withColumn("ts", F.to_timestamp("ts")).coalesce(1)
        write_doris_df(mdf, "live_metrics")
        print(f"[live] epoch={epoch_id} ts={ts} events={total} cells={len(cell_rows)} "
              f"vehicles={veh} lag_ms={lag_ms} top={top['cell_id']}({top['cnt']})")

    query = (
        parsed.writeStream
        .foreachBatch(process_batch)
        .trigger(processingTime=f"{trigger_s} seconds")
        .option("checkpointLocation", checkpoint_dir)
        .start()
    )
    print(f"[live] streaming, trigger={trigger_s}s  (Ctrl-C to stop)")
    query.awaitTermination()


def main():
    ap = argparse.ArgumentParser(description="Live Kafka->Spark->Doris demo")
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--trigger-s", type=int, default=5)
    # /tmp/checkpoints is shared: on bd it is owned by root from the platform
    # benchmark runs, so a demo started as hpcc cannot mkdir under it.
    ap.add_argument("--checkpoint-dir", default="/tmp/checkpoints/live_demo")
    args = ap.parse_args()
    run(args.topic, args.trigger_s, args.checkpoint_dir)


if __name__ == "__main__":
    main()
