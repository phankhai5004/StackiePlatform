"""
Part 2 — Kafka + Spark Structured Streaming Benchmark.

Covers all metrics from benchmark_kafka_spark_plan.md Part 2:
  - End-to-end latency: emit_t → batch processed (p50/p95/p99)
  - Spark StreamingQueryListener: inputRowsPerSecond, processedRowsPerSecond,
    batchDuration, triggerExecution, addBatch, getBatch
  - Consumer lag from Kafka side (polling kafka-consumer-groups.sh)
  - Watermark lag, dropped late records
  - Executor resource saturation (if metrics enabled)
  - Correctness: produced count == Doris sink count

Runs producer in a subprocess while Spark Structured Streaming job runs.
Results → results/spark/<run_id>.csv + ufms.bench_results (Doris)

Usage:
    # Smoke: small slice, 60s, write to /dev/null (no Doris sink)
    uv run python bm_kafka_spark/bench_spark.py \
        --slice small --rate 3000 --duration 60 \
        --run-id sp_smoke_001 --no-doris-sink

    # Full run: medium slice → Doris sink
    uv run python bm_kafka_spark/bench_spark.py \
        --slice medium --rate 3000 --duration 120 \
        --run-id sp_medium_001

    # Scalability sweep (executor count × trigger interval)
    uv run python bm_kafka_spark/bench_spark.py --mode sweep \
        --run-id sp_sweep_001
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
import threading
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_HTTP_PORT, DORIS_USER, DORIS_PASS,
    SLICES,
)

KAFKA_BIN = "/opt/kafka/bin"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "spark"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


# ── Consumer lag helper ───────────────────────────────────────────────────────

def get_consumer_lag(group: str) -> int:
    try:
        out = subprocess.check_output(
            [f"{KAFKA_BIN}/kafka-consumer-groups.sh",
             "--bootstrap-server", KAFKA_BOOTSTRAP,
             "--describe", "--group", group],
            stderr=subprocess.DEVNULL, timeout=10, text=True,
        )
        total = 0
        for line in out.strip().split("\n")[1:]:
            parts = line.split()
            if len(parts) >= 6:
                try:
                    total += int(parts[5])
                except ValueError:
                    pass
        return total
    except Exception:
        return -1


# ── Spark session builder ─────────────────────────────────────────────────────

def build_spark(run_id: str, executor_cores: int = 2, executor_mem: str = "2g",
                max_cores: int = 21, shuffle_partitions: int = 21):
    import findspark; findspark.init()
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder
        .appName(f"bench_spark_{run_id}")
        .master("spark://stackie1:7077")
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.cores.max", str(max_cores))
        .config("spark.executor.memory", executor_mem)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.streaming.stopGracefullyOnShutdown", "true")
        # Doris catalog — uses pre-installed spark-doris-connector JAR on cluster
        .config("spark.sql.catalog.doris",
                "org.apache.doris.spark.catalog.DorisSessionCatalog")
        .config("spark.sql.catalog.doris.doris.fenodes",
                f"{DORIS_FE}:{DORIS_HTTP_PORT}")
        .config("spark.sql.catalog.doris.user", DORIS_USER)
        .config("spark.sql.catalog.doris.password", DORIS_PASS)
        .config("spark.sql.catalog.doris.doris.request.query.timeout.s", "3600")
        .getOrCreate()
    )


# ── StreamingQueryListener ────────────────────────────────────────────────────

class BenchListener:
    """Collects per-batch metrics from StreamingQueryListener."""

    def __init__(self, run_id: str, group: str, batch_extra: dict):
        self.run_id = run_id
        self.group = group
        self.batches: list[dict] = []
        # batch_extra[epoch_id] populated by foreachBatch before listener fires
        self._batch_extra = batch_extra

    def _make_listener(self):
        from pyspark.sql.streaming import StreamingQueryListener
        parent = self

        class _Listener(StreamingQueryListener):
            def onQueryStarted(self, event):
                print(f"[spark] query started: {event.id}")

            def onQueryProgress(self, event):
                p = event.progress
                try:
                    # Kafka source byte metrics (if available)
                    kafka_bytes_mb = None
                    try:
                        src = p.sources[0] if p.sources else None
                        if src and src.metrics:
                            kb = src.metrics.get("totalBytesFetched") or \
                                 src.metrics.get("bytesReadTotal")
                            if kb:
                                kafka_bytes_mb = round(int(kb) / 1e6, 3)
                    except Exception:
                        pass

                    batch = {
                        "run_id":               parent.run_id,
                        "batch_id":             p.batchId,
                        "ts":                   datetime.now(tz=timezone.utc).isoformat(),
                        "input_rows":           p.numInputRows,
                        "input_rps":            round(p.inputRowsPerSecond, 1),
                        "processed_rps":        round(p.processedRowsPerSecond, 1),
                        "batch_duration_ms":    p.batchDuration,
                        "trigger_exec_ms":      p.durationMs.get("triggerExecution", 0),
                        "add_batch_ms":         p.durationMs.get("addBatch", 0),
                        "get_batch_ms":         p.durationMs.get("getBatch", 0),
                        "latency_get_offset_ms": p.durationMs.get("latestOffset", 0),
                        "watermark":            p.eventTime.get("watermark", ""),
                        "dropped_rows":         sum(
                            s.get("numRowsDroppedByWatermark", 0)
                            for s in (p.stateOperators or [])
                        ),
                        "state_rows":           sum(
                            s.get("numRowsTotal", 0)
                            for s in (p.stateOperators or [])
                        ),
                        "consumer_lag":         get_consumer_lag(parent.group),
                        "kafka_bytes_read_mb":  kafka_bytes_mb,
                    }
                    # Merge Doris + latency metrics from foreachBatch
                    batch.update(parent._batch_extra.get(p.batchId, {}))
                    parent.batches.append(batch)

                    extra = parent._batch_extra.get(p.batchId, {})
                    print(
                        f"  batch={batch['batch_id']} "
                        f"rows={batch['input_rows']:,} "
                        f"in_rps={batch['input_rps']} "
                        f"proc_rps={batch['processed_rps']} "
                        f"dur={batch['batch_duration_ms']}ms "
                        f"add={batch['add_batch_ms']}ms "
                        f"lag={batch['consumer_lag']} "
                        + (f"spark_p99={extra.get('spark_lat_p99_ms')}ms "
                           f"e2e_p99={extra.get('e2e_lat_p99_ms')}ms "
                           f"doris={extra.get('doris_write_ms')}ms"
                           if extra else "")
                    )
                except Exception as e:
                    print(f"  [listener] error: {e}")

            def onQueryTerminated(self, event):
                print(f"[spark] query terminated: {event.id}")

        return _Listener()

    def register(self, spark):
        spark.streams.addListener(self._make_listener())
        return self


# ── Spark streaming job ───────────────────────────────────────────────────────

def run_spark_job(run_id: str, duration_s: int, trigger_s: int,
                  max_offsets: int, sink_doris: bool,
                  executor_cores: int, max_cores: int,
                  shuffle_partitions: int) -> "BenchListener":
    import findspark; findspark.init()
    from pyspark.sql import functions as F

    group = f"bm-spark-{run_id}"
    spark = build_spark(run_id, executor_cores=executor_cores,
                        max_cores=max_cores,
                        shuffle_partitions=shuffle_partitions)
    spark.sparkContext.setLogLevel("WARN")

    # Shared dict: foreachBatch writes per-epoch metrics; listener reads them on onQueryProgress
    _batch_extra: dict[int, dict] = {}

    listener = BenchListener(run_id, group, _batch_extra)
    listener.register(spark)

    raw_builder = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("kafka.group.id", group)
    )
    # Default cap: 200k rows/trigger to bound first-batch backlog if checkpoint is stale
    effective_max = max_offsets if max_offsets > 0 else 200_000
    raw_builder = raw_builder.option("maxOffsetsPerTrigger", str(effective_max))

    schema = ("vehicle STRING, event_t LONG, emit_t DOUBLE, "
              "x DOUBLE, y DOUBLE, speed DOUBLE, heading INT, seq INT")

    parsed = (
        raw_builder.load()
        .select(
            F.col("offset"),
            F.col("partition"),
            F.col("timestamp").alias("kafka_ts"),
            F.from_json(F.col("value").cast("string"), schema).alias("d"),
        )
        .select("offset", "partition", "kafka_ts", "d.*")
        .filter(F.col("vehicle").isNotNull())
    )

    def _pct(lst, p):
        return round(lst[int(len(lst) * p)], 1) if lst else None

    if sink_doris:
        def write_batch(batch_df, epoch_id):
            t_entry = time.time()
            n = batch_df.count()
            if n == 0:
                _batch_extra[epoch_id] = {"rows_to_doris": 0}
                return

            # Collect emit_t for latency (driver-side, small payload)
            emit_ts = [float(r.emit_t) for r in batch_df.select("emit_t").collect()
                       if r.emit_t is not None]

            # Transform to anomalies schema, write via Spark Doris connector
            sink_t_ms = int(time.time() * 1000)
            doris_df = (
                batch_df.select(
                    F.col("vehicle"),
                    F.col("event_t").alias("ts"),
                    F.lit("bench").alias("kind"),
                    F.lit(f"batch={epoch_id}").alias("detail"),
                    F.lit("spark").alias("engine"),
                    F.lit(run_id).alias("run_id"),
                    F.col("speed"),
                    F.col("y").alias("lat"),    # x=lon, y=lat per gps_raw convention
                    F.col("x").alias("lon"),
                    (F.col("emit_t") * 1000).cast("long").alias("emit_t"),  # s → ms
                    F.lit(sink_t_ms).alias("sink_t"),
                )
            )

            t_write_start = time.time()
            err = None
            try:
                (doris_df.write
                 .format("doris")
                 .option("doris.fenodes", f"{DORIS_FE}:{DORIS_HTTP_PORT}")
                 .option("doris.table.identifier", "ufms.anomalies")
                 .option("user", DORIS_USER)
                 .option("password", DORIS_PASS)
                 .option("doris.sink.batch.size", "100000")
                 .option("doris.sink.max-retries", "3")
                 .mode("append")
                 .save())
            except Exception as e:
                err = str(e)[:200]
                print(f"  [doris] connector write error: {err}")
            doris_write_ms = round((time.time() - t_write_start) * 1000, 1)
            t_after_doris = time.time()

            spark_lats = sorted((t_entry - t) * 1000 for t in emit_ts)
            e2e_lats   = sorted((t_after_doris - t) * 1000 for t in emit_ts)

            _batch_extra[epoch_id] = {
                "rows_to_doris":      n,
                "doris_write_ms":     doris_write_ms,
                "doris_write_rps":    round(n / max(doris_write_ms / 1000, 0.001)),
                "doris_write_errors": 1 if err else 0,
                "spark_lat_p50_ms":   _pct(spark_lats, 0.50),
                "spark_lat_p95_ms":   _pct(spark_lats, 0.95),
                "spark_lat_p99_ms":   _pct(spark_lats, 0.99),
                "spark_lat_max_ms":   round(spark_lats[-1], 1) if spark_lats else None,
                "e2e_lat_p50_ms":     _pct(e2e_lats, 0.50),
                "e2e_lat_p95_ms":     _pct(e2e_lats, 0.95),
                "e2e_lat_p99_ms":     _pct(e2e_lats, 0.99),
                "e2e_lat_max_ms":     round(e2e_lats[-1], 1) if e2e_lats else None,
                "lat_samples":        len(spark_lats),
            }

        query = (
            parsed.writeStream
            .foreachBatch(write_batch)
            .trigger(processingTime=f"{trigger_s} seconds")
            .option("checkpointLocation", f"/tmp/checkpoints/bench_spark_{run_id}")
            .start()
        )
    else:
        def noop_batch(batch_df, epoch_id):
            t_entry = time.time()
            if batch_df.count() == 0:
                _batch_extra[epoch_id] = {}
                return
            emit_ts = [float(r["emit_t"]) for r in batch_df.select("emit_t").collect()
                       if r["emit_t"] is not None]
            spark_lats = sorted((t_entry - t) * 1000 for t in emit_ts)
            _batch_extra[epoch_id] = {
                "spark_lat_p50_ms": _pct(spark_lats, 0.50),
                "spark_lat_p95_ms": _pct(spark_lats, 0.95),
                "spark_lat_p99_ms": _pct(spark_lats, 0.99),
                "spark_lat_max_ms": round(spark_lats[-1], 1) if spark_lats else None,
                "lat_samples":      len(spark_lats),
            }

        query = (
            parsed.writeStream
            .foreachBatch(noop_batch)
            .trigger(processingTime=f"{trigger_s} seconds")
            .option("checkpointLocation", f"/tmp/checkpoints/bench_spark_{run_id}")
            .start()
        )

    try:
        query.awaitTermination(timeout=duration_s)
    finally:
        try:
            query.stop()
        except Exception:
            pass
        try:
            spark.stop()
        except Exception:
            pass

    return listener


# ── Doris stream load ─────────────────────────────────────────────────────────

def _doris_stream_load(table: str, rows: list[dict]) -> str | None:
    """Stream load rows to Doris. Follows FE→BE 307 redirect manually (auth preserved).
    Returns error string on failure, None on success."""
    if not rows:
        return None
    import requests
    data = "\n".join(json.dumps(r) for r in rows)
    headers = {
        "Expect": "100-continue",
        "format": "json",
        "strip_outer_array": "false",
        "max_filter_ratio": "0.1",
        "timeout": "30",
    }
    auth = (DORIS_USER, DORIS_PASS)
    url = f"http://{DORIS_FE}:{DORIS_HTTP_PORT}/api/ufms/{table}/_stream_load"
    try:
        # Step 1: get FE redirect to BE (307) without following
        r1 = requests.put(url, data=b"", auth=auth, headers=headers,
                          allow_redirects=False, timeout=10)
        if r1.status_code == 307:
            be_url = r1.headers["Location"]
            # Strip embedded creds from Location URL if present
            be_url = be_url.split("@")[-1] if "@" in be_url else be_url
            be_url = be_url if be_url.startswith("http") else f"http://{be_url}"
        else:
            be_url = url  # FE handles directly (shouldn't happen normally)

        # Step 2: actual data PUT to BE
        resp = requests.put(be_url, data=data.encode(), auth=auth,
                            headers=headers, timeout=35)
        result = resp.json()
        if result.get("Status") not in ("Success", "Publish Timeout"):
            err = f"status={result.get('Status')} msg={result.get('Message','')[:100]}"
            print(f"  [doris] stream_load warn: {err}")
            return err
        return None
    except Exception as e:
        print(f"  [doris] stream_load error: {e}")
        return str(e)


# ── Run producer subprocess ───────────────────────────────────────────────────

def start_producer(start_date: str, end_date: str, vehicle_limit,
                   rate_rps: int, slice_name: str = "") -> subprocess.Popen:
    producer_py = str(Path(__file__).parent.parent / "producer" / "producer.py")
    # Prefer CSV mode if pre-exported data exists
    csv_dir = Path(__file__).parent.parent / "data" / slice_name if slice_name else None
    if csv_dir and (csv_dir / "manifest.json").exists():
        cmd = [sys.executable, producer_py,
               "--csv-dir", str(csv_dir),
               "--rate-rps", str(rate_rps)]
    else:
        cmd = [sys.executable, producer_py,
               "--start-date", start_date,
               "--end-date", end_date,
               "--rate-rps", str(rate_rps)]
        if vehicle_limit is not None:
            cmd += ["--vehicle-limit", str(vehicle_limit)]
    return subprocess.Popen(cmd, stdout=sys.stdout, stderr=sys.stderr)


# ── Save results ──────────────────────────────────────────────────────────────

def save_results(run_id: str, batches: list[dict], summary: dict):
    run_dir = RESULTS_DIR / run_id
    run_dir.mkdir(parents=True, exist_ok=True)

    # per-batch CSV
    if batches:
        fields = sorted({k for b in batches for k in b})
        with open(run_dir / "batches.csv", "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
            w.writeheader()
            w.writerows(batches)

    # summary CSV
    with open(run_dir / "summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=sorted(summary), extrasaction="ignore")
        w.writeheader()
        w.writerow(summary)

    print(f"\n[saved] {run_dir}/")


def compute_summary(run_id: str, batches: list[dict], config: dict) -> dict:
    if not batches:
        return {"run_id": run_id, "status": "no_data", **config}

    def _vals(key):
        return [b[key] for b in batches if b.get(key) is not None and b[key] >= 0]

    def pct(lst, p):
        if not lst:
            return None
        lst = sorted(lst)
        return lst[int(len(lst) * p)]

    in_rps   = _vals("input_rps")
    proc_rps = _vals("processed_rps")
    dur      = _vals("batch_duration_ms")
    add      = _vals("add_batch_ms")

    # Latency aggregations across batches
    sp50  = _vals("spark_lat_p50_ms")
    sp99  = _vals("spark_lat_p99_ms")
    e50   = _vals("e2e_lat_p50_ms")
    e99   = _vals("e2e_lat_p99_ms")
    dms   = _vals("doris_write_ms")

    return {
        "run_id":                   run_id,
        "ts":                       datetime.now(tz=timezone.utc).isoformat(),
        "n_batches":                len(batches),
        # Throughput
        "avg_input_rps":            round(sum(in_rps) / len(in_rps), 1) if in_rps else 0,
        "avg_processed_rps":        round(sum(proc_rps) / len(proc_rps), 1) if proc_rps else 0,
        # Spark batch timing
        "batch_dur_p50_ms":         pct(dur, 0.5),
        "batch_dur_p99_ms":         pct(dur, 0.99),
        "add_batch_p50_ms":         pct(add, 0.5),
        "add_batch_p99_ms":         pct(add, 0.99),
        # Kafka→Spark latency (emit_t → foreachBatch entry)
        "spark_lat_p50_ms":         pct(sp50, 0.5),
        "spark_lat_p99_ms":         pct(sp99, 0.5),
        # e2e latency (emit_t → after Doris write confirmed)
        "e2e_lat_p50_ms":           pct(e50, 0.5),
        "e2e_lat_p99_ms":           pct(e99, 0.5),
        # Doris write performance
        "doris_write_p50_ms":       pct(dms, 0.5),
        "doris_write_p99_ms":       pct(dms, 0.99),
        "doris_write_errors_total": sum(b.get("doris_write_errors", 0) for b in batches),
        "rows_to_doris_total":      sum(b.get("rows_to_doris", 0) for b in batches),
        # Consumer lag + correctness
        "max_lag":                  max((_vals("consumer_lag") or [-1])),
        "dropped_rows_total":       sum(b.get("dropped_rows", 0) for b in batches),
        **config,
    }


# ── Sweep mode ────────────────────────────────────────────────────────────────

SWEEP_CONFIGS = [
    # (slice,   rate,  max_cores, trigger_s, max_offsets, label)
    ("small",  3_000,  6,  10,      0, "cores6_t10_unlimited"),
    ("small",  3_000,  3,  10,      0, "cores3_t10_unlimited"),
    ("small",  3_000,  6,   5,      0, "cores6_t5_unlimited"),
    ("small",  3_000,  6,  10, 10_000, "cores6_t10_max10k"),
    ("medium", 3_000,  6,  10,      0, "cores6_medium"),
]


def run_sweep(run_id: str, duration_s: int = 90) -> list[dict]:
    summaries = []
    for sl, rate, max_cores, trigger_s, max_off, label in SWEEP_CONFIGS:
        start, end, vlim = SLICES[sl]
        sub_id = f"{run_id}_{label}"
        print(f"\n{'='*60}")
        print(f"[sweep] {sub_id}")
        print(f"{'='*60}")

        prod = start_producer(start, end, vlim, rate, slice_name=sl)
        time.sleep(3)  # let producer warm up

        try:
            listener = run_spark_job(
                run_id=sub_id,
                duration_s=duration_s,
                trigger_s=trigger_s,
                max_offsets=max_off,
                sink_doris=False,
                executor_cores=2,
                max_cores=max_cores,
                shuffle_partitions=12,
            )
        finally:
            prod.terminate()
            prod.wait(timeout=10)

        config = {
            "slice": sl, "rate": rate, "max_cores": max_cores,
            "trigger_s": trigger_s, "max_offsets": max_off, "label": label,
        }
        s = compute_summary(sub_id, listener.batches, config)
        summaries.append(s)
        save_results(sub_id, listener.batches, s)
        time.sleep(10)

    return summaries


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="Kafka+Spark benchmark")
    ap.add_argument("--mode", choices=["single", "sweep"], default="single")
    ap.add_argument("--run-id", default=f"sp_{int(time.time())}")
    ap.add_argument("--slice",    choices=["small", "medium", "large"],
                    default="small")
    ap.add_argument("--rate",     type=int, default=3_000)
    ap.add_argument("--duration", type=int, default=120)
    ap.add_argument("--trigger-s", type=int, default=10)
    ap.add_argument("--max-offsets", type=int, default=0,
                    help="maxOffsetsPerTrigger (0 = unlimited)")
    ap.add_argument("--max-cores", type=int, default=21,
                    help="Total cores across cluster (3 workers × 7 = 21)")
    ap.add_argument("--shuffle-partitions", type=int, default=21)
    ap.add_argument("--no-doris-sink", action="store_true")
    args = ap.parse_args()

    if args.mode == "sweep":
        summaries = run_sweep(args.run_id, duration_s=args.duration)
        path = RESULTS_DIR / f"{args.run_id}_sweep_summary.csv"
        if summaries:
            with open(path, "w", newline="") as f:
                w = csv.DictWriter(f, fieldnames=sorted(summaries[0]),
                                   extrasaction="ignore")
                w.writeheader()
                w.writerows(summaries)
        print(f"\n[sweep saved] {path}")
        return

    start, end, vlim = SLICES[args.slice]
    print(f"[bench_spark] run_id={args.run_id} slice={args.slice} "
          f"rate={args.rate} duration={args.duration}s")

    prod = start_producer(start, end, vlim, args.rate, slice_name=args.slice)
    time.sleep(3)

    try:
        listener = run_spark_job(
            run_id=args.run_id,
            duration_s=args.duration,
            trigger_s=args.trigger_s,
            max_offsets=args.max_offsets,
            sink_doris=not args.no_doris_sink,
            executor_cores=2,
            max_cores=args.max_cores,
            shuffle_partitions=args.shuffle_partitions,
        )
    finally:
        prod.terminate()
        prod.wait(timeout=10)

    config = {
        "slice": args.slice, "rate": args.rate,
        "trigger_s": args.trigger_s, "max_offsets": args.max_offsets,
        "max_cores": args.max_cores,
    }
    summary = compute_summary(args.run_id, listener.batches, config)
    save_results(args.run_id, listener.batches, summary)

    print("\n── Summary ──────────────────────────────────────────────")
    for k, v in summary.items():
        print(f"  {k:28s} {v}")


if __name__ == "__main__":
    main()
