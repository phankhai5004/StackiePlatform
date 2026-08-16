"""
PySpark Structured Streaming top-K with pluggable sketch.

Driver-side window state: all events in a micro-batch update a dict of
sketches keyed by (window_start, window_end). When the inferred watermark
passes window_end, the window is emitted.

Limitation: state lives on the driver — not distributed. Suitable for
HCM's ~5000 H3 cells. For global cardinality, replace foreachBatch state
with applyInPandasWithState (see comments below).

Usage:
    spark-submit --master spark://stackie1:7077 \
        --conf spark.sql.shuffle.partitions=12 \
        engines/spark/topk.py \
        --algo ss --epsilon 0.01 --k 10 --run-id spark_ss_001

    # For exact baseline:
    spark-submit ... engines/spark/topk.py --algo exact --run-id spark_exact_001
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    get_windows, geo_to_h3, ts_to_dt, write_doris_df,
)
from stackie.sketches import make_sketch


def build_spark(app_name: str):
    import findspark
    findspark.init()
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


def run(algo: str, epsilon: float, k: int, run_id: str,
        topic: str, trigger_s: int) -> None:
    spark = build_spark(f"topk_{algo}_{run_id}")
    spark.sparkContext.setLogLevel("WARN")
    # `stackie` is editable-installed in the shared venv on every worker
    # (uv sync), so `from stackie...` imports resolve without addPyFile shipping.

    from pyspark.sql import functions as F
    from pyspark.sql.types import (StringType, StructType, StructField,
                                   IntegerType, LongType, DoubleType)

    # topk_cells columns (datetimes built as strings then cast). The native
    # connector V2 write needs every table column, including sink_t.
    topk_schema = StructType([
        StructField("window_end", StringType()), StructField("engine", StringType()),
        StructField("algo", StringType()), StructField("run_id", StringType()),
        StructField("rank", IntegerType()), StructField("cell_id", StringType()),
        StructField("approx_cnt", LongType()), StructField("emit_t", StringType()),
        StructField("latency_ms", DoubleType()), StructField("sink_t", StringType()),
    ])

    _res = 8

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        if hasattr(_h3, "latlng_to_cell"):
            return _h3.latlng_to_cell(float(lat), float(lon), _res)
        return _h3.geo_to_h3(float(lat), float(lon), _res)

    h3_udf = F.udf(_h3_cell, StringType())

    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", f"topk-spark-{run_id}")
        .load()
    )

    parsed = (
        raw.select(F.col("value").cast("string").alias("raw"))
        .select(F.from_json(F.col("raw"), schema="event_t LONG, x DOUBLE, y DOUBLE, "
                            "vehicle STRING, driver STRING, speed DOUBLE, "
                            "emit_t DOUBLE").alias("d"))
        .select("d.*")
        .filter(F.col("event_t").isNotNull())
        .withColumn("h3_cell", h3_udf(F.col("y"), F.col("x")))
        .withColumn("event_ts", F.to_timestamp(F.col("event_t")))
    )

    # --- Driver-side sketch state shared across foreachBatch calls ---
    _state: dict = {}      # (ws, we) -> sketch
    _max_emit: dict = {}   # (ws, we) -> max producer emit_t (s) seen, for e2e latency
    _max_t: list = [0]     # mutable int via list
    _emitted: set = set()  # (ws, we) already emitted: ignore stragglers (see below)

    def process_batch(batch_df, epoch_id):
        rows = batch_df.collect()
        if not rows:
            return

        for row in rows:
            t = int(row["event_t"])
            et = float(row["emit_t"] or 0)   # producer wall-clock ingest time (s)
            cell = row["h3_cell"] or "unknown"
            if t > _max_t[0]:
                _max_t[0] = t
            for ws, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                key = (ws, we)
                # Window already closed+emitted in a prior batch: a late straggler
                # would recreate the state with only itself and overwrite the good
                # rows via the topk_cells UNIQUE KEY. Drop it (past-watermark late).
                if key in _emitted:
                    continue
                if key not in _state:
                    _state[key] = make_sketch(algo, k, epsilon)
                sk = _state[key]
                sk.update(cell)
                if et > _max_emit.get(key, 0.0):
                    _max_emit[key] = et

        watermark_t = _max_t[0] - WATERMARK_S
        to_emit = sorted([(ws, we) for (ws, we) in _state if we <= watermark_t])

        if to_emit:
            output_rows = []
            emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
            now_ms = time.time() * 1000.0
            for ws, we in to_emit:
                sk = _state.pop((ws, we))
                _emitted.add((ws, we))
                # e2e latency = sink wall-clock − latest producer ingest time in window
                max_emit = _max_emit.pop((ws, we), 0.0)
                lat_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit > 0 else None
                for rank, (cell, cnt) in enumerate(sk.topk(k), 1):
                    output_rows.append({
                        "window_end": ts_to_dt(we),
                        "engine":     "spark",
                        "algo":       algo,
                        "run_id":     run_id,
                        "rank":       rank,
                        "cell_id":    cell,
                        "approx_cnt": int(cnt),
                        "emit_t":     emit_dt,
                        "latency_ms": lat_ms,
                        "sink_t":     emit_dt,
                    })
            if output_rows:
                df = spark.createDataFrame(output_rows, topk_schema)
                for c in ("window_end", "emit_t", "sink_t"):
                    df = df.withColumn(c, F.to_timestamp(c))
                write_doris_df(df, "topk_cells")
                print(f"[spark/{algo}] epoch={epoch_id} emitted {len(to_emit)} windows "
                      f"({len(output_rows)} rows) max_event_t={_max_t[0]} "
                      f"active={len(_state)}")

    query = (
        parsed.writeStream
        .foreachBatch(process_batch)
        .trigger(processingTime=f"{trigger_s} seconds")
        .option("checkpointLocation", f"/tmp/checkpoints/topk_{run_id}")
        .start()
    )

    print(f"[spark/{algo}] run_id={run_id} streaming…  (Ctrl-C to stop)")
    query.awaitTermination()


def main():
    ap = argparse.ArgumentParser(description="Spark Structured Streaming top-K")
    ap.add_argument("--algo", default="ss", choices=["ss", "mg", "cms", "lc", "exact"])
    ap.add_argument("--epsilon", type=float, default=0.01)
    ap.add_argument("--k", type=int, default=K)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--trigger-s", type=int, default=10,
                    help="Micro-batch trigger interval in seconds")
    args = ap.parse_args()

    run(args.algo, args.epsilon, args.k, args.run_id, args.topic, args.trigger_s)


if __name__ == "__main__":
    main()
