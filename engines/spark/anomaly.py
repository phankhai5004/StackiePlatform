"""
PySpark Structured Streaming online speed-anomaly detection with a pluggable
detector. Sibling of engines/spark/topk.py: same Kafka source, same sliding-window
watermark machinery, same Doris Stream Load sink, different per-window computation.

Where topk.py keeps one heavy-hitter sketch per window, this job keeps a per-window
(sum, count) of speed per H3 cell and one persistent online detector per cell. When a
window closes (watermark passes window_end), each cell's mean speed becomes one new
observation in that cell's detector time series: the detector scores it (past-only),
the flag is recorded, then the detector learns it. Output -> ufms.cell_anomalies.

Detector state is keyed by cell (not window) and persists across windows, so the
detector sees each cell's window-mean speed in time order, exactly as the offline
oracle (bench/anomaly_oracle.py) does with full hindsight.

Usage:
    spark-submit --master spark://stackie1:7077 \
        --conf spark.sql.shuffle.partitions=12 \
        engines/spark/anomaly.py \
        --detector ewma_z --run-id spark_ewma_001
"""
import argparse
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S,
    get_windows, ts_to_dt, write_doris_df,
)
from stackie.detectors import make_detector


DETECTORS = ["ewma_z", "welford_z", "hst", "pagehinkley",
             "adwin", "holt_winters", "quantile", "loda"]


def detector_kwargs(detector: str, threshold):
    """Map a generic --threshold onto each detector's threshold parameter."""
    if threshold is None:
        return {}
    return {"lam": threshold} if detector == "pagehinkley" else {"threshold": threshold}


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


def run(detector: str, threshold, run_id: str, topic: str,
        trigger_s: int, min_count: int) -> None:
    spark = build_spark(f"anomaly_{detector}_{run_id}")
    spark.sparkContext.setLogLevel("WARN")

    from pyspark.sql import functions as F
    from pyspark.sql.types import (StringType, StructType, StructField,
                                   DoubleType, BooleanType)

    # cell_anomalies columns (datetimes built as strings then cast); sink_t required
    # by the native connector V2 write.
    anom_schema = StructType([
        StructField("window_end", StringType()), StructField("engine", StringType()),
        StructField("detector", StringType()), StructField("run_id", StringType()),
        StructField("cell_id", StringType()), StructField("mean_speed", DoubleType()),
        StructField("score", DoubleType()), StructField("is_anomaly", BooleanType()),
        StructField("emit_t", StringType()), StructField("latency_ms", DoubleType()),
        StructField("sink_t", StringType()),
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
        .option("kafka.group.id", f"anomaly-spark-{run_id}")
        .load()
    )

    parsed = (
        raw.select(F.col("value").cast("string").alias("raw"))
        .select(F.from_json(F.col("raw"), schema="event_t LONG, x DOUBLE, y DOUBLE, "
                            "vehicle STRING, driver STRING, speed DOUBLE, "
                            "emit_t DOUBLE").alias("d"))
        .select("d.*")
        .filter(F.col("event_t").isNotNull() & F.col("speed").isNotNull())
        .withColumn("h3_cell", h3_udf(F.col("y"), F.col("x")))
    )

    kw = detector_kwargs(detector, threshold)

    # --- Driver-side state ---
    _state: dict = {}        # (ws, we) -> {cell: [speed_sum, count]}
    _max_emit: dict = {}     # (ws, we) -> max producer emit_t (s) seen
    _detectors: dict = {}    # cell -> detector (persists across windows, time-ordered)
    _max_t: list = [0]
    _emitted: set = set()

    def process_batch(batch_df, epoch_id):
        rows = batch_df.collect()
        if not rows:
            return

        for row in rows:
            t = int(row["event_t"])
            sp = float(row["speed"])
            et = float(row["emit_t"] or 0)
            cell = row["h3_cell"] or "unknown"
            if t > _max_t[0]:
                _max_t[0] = t
            for ws, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                key = (ws, we)
                if key in _emitted:
                    continue
                cells = _state.setdefault(key, {})
                acc = cells.get(cell)
                if acc is None:
                    cells[cell] = [sp, 1]
                else:
                    acc[0] += sp
                    acc[1] += 1
                if et > _max_emit.get(key, 0.0):
                    _max_emit[key] = et

        watermark_t = _max_t[0] - WATERMARK_S
        # closed windows in window_end order so each cell's detector sees its
        # window-mean series in time order
        to_emit = sorted([(ws, we) for (ws, we) in _state if we <= watermark_t])
        if not to_emit:
            return

        output_rows = []
        emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        now_ms = time.time() * 1000.0
        for ws, we in to_emit:
            cells = _state.pop((ws, we))
            _emitted.add((ws, we))
            max_emit = _max_emit.pop((ws, we), 0.0)
            lat_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit > 0 else None
            we_dt = ts_to_dt(we)
            for cell, (s_sum, s_cnt) in cells.items():
                if s_cnt < min_count:
                    continue
                mean = s_sum / s_cnt
                det = _detectors.get(cell)
                if det is None:
                    det = _detectors[cell] = make_detector(detector, **kw)
                score = det.score(mean)        # past-only
                flag = det.is_anomaly(mean)
                det.update(mean)               # then learn
                output_rows.append({
                    "window_end": we_dt,
                    "engine":     "spark",
                    "detector":   detector,
                    "run_id":     run_id,
                    "cell_id":    cell,
                    "mean_speed": round(mean, 3),
                    "score":      round(float(score), 5),
                    "is_anomaly": bool(flag),
                    "emit_t":     emit_dt,
                    "latency_ms": lat_ms,
                    "sink_t":     emit_dt,
                })
        if output_rows:
            df = spark.createDataFrame(output_rows, anom_schema)
            for c in ("window_end", "emit_t", "sink_t"):
                df = df.withColumn(c, F.to_timestamp(c))
            write_doris_df(df, "cell_anomalies")
            print(f"[spark/{detector}] epoch={epoch_id} emitted {len(to_emit)} windows "
                  f"({len(output_rows)} rows) cells_tracked={len(_detectors)} "
                  f"max_event_t={_max_t[0]} active={len(_state)}")

    query = (
        parsed.writeStream
        .foreachBatch(process_batch)
        .trigger(processingTime=f"{trigger_s} seconds")
        .option("checkpointLocation", f"/tmp/checkpoints/anomaly_{run_id}")
        .start()
    )

    print(f"[spark/{detector}] run_id={run_id} streaming…  (Ctrl-C to stop)")
    query.awaitTermination()


def main():
    ap = argparse.ArgumentParser(description="Spark Structured Streaming speed-anomaly")
    ap.add_argument("--detector", default="ewma_z", choices=DETECTORS)
    ap.add_argument("--threshold", type=float, default=None,
                    help="override detector threshold (lambda for pagehinkley)")
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--trigger-s", type=int, default=10,
                    help="Micro-batch trigger interval in seconds")
    ap.add_argument("--min-count", type=int, default=5,
                    help="min events for a cell in a window before it is scored")
    args = ap.parse_args()

    run(args.detector, args.threshold, args.run_id, args.topic,
        args.trigger_s, args.min_count)


if __name__ == "__main__":
    main()
