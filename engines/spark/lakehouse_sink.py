"""
Parameterised streaming sink: Kafka -> Spark Structured Streaming -> {Doris,
Iceberg, Delta, Hudi}. One job, one sink flag — the symmetric write path for the
platform benchmark (docs/platform_benchmark_plan.md). Same Kafka read + H3 res-8
per-cell aggregate as engines/spark/live_demo.py, but the per-micro-batch result
goes to the chosen sink via its NATIVE connector (no HTTP Stream Load; see memory
doris-write-via-connector).

  --sink doris    -> ufms.platform_cells_speed via spark-doris-connector
  --sink iceberg  -> iceberg.ufms.platform_cells_spark (Gravitino REST catalog, RustFS)

Scope: Doris + Iceberg only (Delta/Hudi dropped — not Flink-compatible on RustFS).

Run (jars/catalogs come from /opt/spark/conf/spark-defaults.conf, staged by
cluster/stage_lakehouse.sh):

    PYSPARK_PYTHON=.venv/bin/python PYSPARK_DRIVER_PYTHON=.venv/bin/python \
    spark-submit --master spark://stackie1:7077 \
        engines/spark/lakehouse_sink.py --sink iceberg --once
"""
import argparse
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    DORIS_FE, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS,
)

H3_RES = 8
S3_BUCKET = "stackie"
LAKE_PREFIX = f"s3a://{S3_BUCKET}/lakehouse"
ICEBERG_TABLE = "iceberg.ufms.platform_cells_spark"


def build_spark(app_name: str):
    try:
        import findspark; findspark.init()
    except ModuleNotFoundError:
        pass  # under spark-submit pyspark is already on the path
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


# ── sink writers (each takes the per-batch aggregate DataFrame) ────────────────

def _write_doris(df):
    # df already carries every target-table column (agg process_batch adds sink_t; raw does not).
    (df.write.format("doris")
        .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
        .option("doris.table.identifier", _doris_target())
        .option("user", DORIS_USER)
        .option("password", DORIS_PASS)
        .mode("append").save())


def _write_iceberg(df):
    df.writeTo(_iceberg_target()).append()


# overridable targets (fresh names sidestep the bloated platform_cells_*; raw uses platform_raw*)
_ICEBERG_TARGET = ICEBERG_TABLE
_DORIS_TARGET = "ufms.platform_cells_speed"


def _iceberg_target():
    return _ICEBERG_TARGET


def _doris_target():
    return _DORIS_TARGET


# Scope: Doris + Iceberg only (Delta/Hudi dropped — not Flink-compatible on RustFS).
SINKS = {"doris": _write_doris, "iceberg": _write_iceberg}


# Streaming writers commit once per micro-batch, so without bounded metadata the table
# accumulates a *.metadata.json per commit (each cumulative -> tens of MB), since Iceberg
# never deletes old metadata.json by default and expire_snapshots does not touch them.
# These properties keep metadata.json bounded, auto-merge per-commit manifests, target a
# sane data-file size, and pin the Parquet compression codec (Axis 3 codec sweep). Applied
# on create AND via ALTER so pre-existing tables get them.
def _iceberg_tblprops(codec: str) -> str:
    return (
        "'write.metadata.delete-after-commit.enabled'='true',"
        "'write.metadata.previous-versions-max'='10',"
        "'commit.manifest-merge.enabled'='true',"
        "'write.target-file-size-bytes'='134217728',"
        f"'write.parquet.compression-codec'='{codec}'"
    )


def _ensure_iceberg_table(spark, codec: str):
    props = _iceberg_tblprops(codec)
    tbl = _iceberg_target()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.ufms")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tbl} (
            window_end TIMESTAMP, cell_id STRING, cnt BIGINT,
            n_vehicles INT, avg_speed DOUBLE, emit_t TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES ({props})
    """)
    spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ({props})")


RAW_ICEBERG_TABLE = "iceberg.ufms.platform_raw"


def _ensure_raw_iceberg_table(spark, codec):
    props = _iceberg_tblprops(codec)
    tbl = _iceberg_target()
    spark.sql("CREATE NAMESPACE IF NOT EXISTS iceberg.ufms")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {tbl} (
            vehicle STRING, event_t BIGINT, speed DOUBLE, x DOUBLE, y DOUBLE, emit_t TIMESTAMP
        ) USING iceberg TBLPROPERTIES ({props})""")
    spark.sql(f"ALTER TABLE {tbl} SET TBLPROPERTIES ({props})")


def run(sink: str, topic: str, trigger_s: int, once: bool, max_batches: int,
        codec: str = "zstd", table: str = "", raw: bool = False) -> None:
    global _ICEBERG_TARGET, _DORIS_TARGET
    if raw:
        _ICEBERG_TARGET, _DORIS_TARGET = RAW_ICEBERG_TABLE, "ufms.platform_raw_speed"
    if table:
        if sink == "iceberg":
            _ICEBERG_TARGET = table if "." in table else f"iceberg.ufms.{table}"
        else:
            _DORIS_TARGET = table if "." in table else f"ufms.{table}"
    spark = build_spark(f"lakehouse_sink_{sink}{'_raw' if raw else ''}")
    spark.sparkContext.setLogLevel("WARN")
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    if sink == "iceberg":
        (_ensure_raw_iceberg_table if raw else _ensure_iceberg_table)(spark, codec)
    writer = SINKS[sink]

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        if hasattr(_h3, "latlng_to_cell"):
            return _h3.latlng_to_cell(float(lat), float(lon), H3_RES)
        return _h3.geo_to_h3(float(lat), float(lon), H3_RES)
    h3_udf = F.udf(_h3_cell, StringType())

    src = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest" if once else "latest")
        .option("failOnDataLoss", "false")
        .load()
    )
    parsed = (
        src.select(F.col("value").cast("string").alias("raw"))
        .select(F.from_json(
            F.col("raw"),
            schema="event_t LONG, x DOUBLE, y DOUBLE, vehicle STRING, "
                   "speed DOUBLE, emit_t DOUBLE").alias("d"))
        .select("d.*")
        .filter(F.col("vehicle").isNotNull())
        .filter((F.col("x").between(106.30, 107.05)) & (F.col("y").between(10.35, 11.20)))
    )
    if not raw:
        parsed = parsed.withColumn("cell_id", h3_udf(F.col("y"), F.col("x")))

    state = {"n": 0}

    def process_batch(batch_df, epoch_id):
        now = datetime.now()
        if raw:
            # pass-through: append the raw events (no aggregation)
            out = batch_df.select(
                "vehicle", F.col("event_t").cast("bigint"), "speed", "x", "y",
                F.coalesce(F.col("emit_t").cast("timestamp"),
                           F.lit(now).cast("timestamp")).alias("emit_t"))
        else:
            out = (batch_df.groupBy("cell_id")
                   .agg(F.count("*").cast("bigint").alias("cnt"),
                        F.countDistinct("vehicle").cast("int").alias("n_vehicles"),
                        F.avg("speed").alias("avg_speed"),
                        F.max("emit_t").alias("max_emit"))
                   .withColumn("window_end", F.lit(now).cast("timestamp"))
                   .withColumn("emit_t", F.coalesce(F.col("max_emit").cast("timestamp"),
                                                    F.lit(now).cast("timestamp")))
                   .select("window_end", "cell_id", "cnt", "n_vehicles", "avg_speed", "emit_t"))
            if sink == "doris":
                out = out.withColumn("sink_t", F.current_timestamp())
        n = out.count()
        if n:
            writer(out)
        state["n"] += 1
        print(f"[{sink}] epoch={epoch_id} rows={n} batches={state['n']}")
        if max_batches and state["n"] >= max_batches:
            print(f"[{sink}] reached --max-batches={max_batches}, stopping")
            raise KeyboardInterrupt

    q = (parsed.writeStream.foreachBatch(process_batch)
         .option("checkpointLocation", f"/tmp/checkpoints/lakehouse_{sink}"))
    q = q.trigger(availableNow=True) if once else q.trigger(processingTime=f"{trigger_s} seconds")
    query = q.start()
    print(f"[{sink}] streaming (once={once} trigger={trigger_s}s)")
    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        query.stop()
    print(f"[{sink}] done, batches={state['n']}")


def main():
    ap = argparse.ArgumentParser(description="Kafka -> Spark -> {doris,iceberg,delta,hudi}")
    ap.add_argument("--sink", required=True, choices=list(SINKS))
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--trigger-s", type=int, default=5)
    ap.add_argument("--once", action="store_true", help="trigger=availableNow then stop (smoke)")
    ap.add_argument("--max-batches", type=int, default=0, help="stop after N micro-batches (0=unbounded)")
    ap.add_argument("--codec", default="zstd", choices=["zstd", "lz4", "snappy", "gzip"],
                    help="Iceberg Parquet compression codec (Axis 3 codec sweep); "
                         "ignored by the doris sink (warehouse storage codec is table-level)")
    ap.add_argument("--table", default="",
                    help="override target table for the active sink (bare name -> ufms.<name> for "
                         "doris / iceberg.ufms.<name> for iceberg)")
    ap.add_argument("--raw", action="store_true",
                    help="pass-through: append raw events (no H3 aggregation) to a raw table")
    args = ap.parse_args()
    run(args.sink, args.topic, args.trigger_s, args.once, args.max_batches,
        args.codec, args.table, args.raw)


if __name__ == "__main__":
    main()
