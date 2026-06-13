# Kafka + Spark Cluster Benchmark Plan

Stress test plan for thesis cluster (`stackie1`/`stackie2`/`stackie3`) targeting **3000 vehicles** of UFMS GPS telemetry. Three layers:

1. **Kafka-only** — broker capacity, durability, latency.
2. **Kafka + Spark Structured Streaming** — end-to-end pipeline under load.
3. **Full e2e with Doris sink** — producer → Kafka → Spark → Doris, latency decomposed at each hop.

Cluster reference: see `CLAUDE.md`. Topic: `ufms.telemetry` (12 partitions, replication 3, zstd). Source data: `stackie.gps_raw` in Doris (~1B rows, 2,715 vehicles June 2025). Sink tables: `ufms.*` per `4_angles.md`.

**Cluster capacity (verified):** 3 Spark workers × 7 cores = **21 cores total**. Kafka 3-broker KRaft, 120k msg/s raw peak.

---

## Part 1 — Kafka Cluster Benchmark

### 1.1 Throughput
- **Messages/sec produced** — target = 3000 vehicles × emit rate (1 Hz → 3000 msg/s, 5 Hz → 15000 msg/s).
- **MB/sec produced** — payload bytes × rate. Compare vs broker NIC bandwidth.
- **Messages/sec consumed** per consumer group — must keep up with produce rate.
- **Per-partition throughput** — 12 partitions, check skew across vehicle-key hashing.

### 1.2 Latency (critical for streaming anomaly detection)
- **Producer end-to-end latency** — `send()` → ack. p50/p95/p99/p999.
- **Producer queue time** — batching delay inside producer buffer.
- **Consumer lag** — `kafka-consumer-groups.sh --describe`. Steady-state ~0.
- **End-to-end latency** — producer wall-clock ts → consumer poll ts. Embed timestamp in payload.

### 1.3 Broker health (JMX)
- **Request latency** — `Produce` / `Fetch` p99 (`kafka.network:type=RequestMetrics`).
- **Under-replicated partitions** — must stay 0.
- **ISR shrinks / expands** — replication stress signal.
- **Request handler idle %** — < 30% = CPU saturating.
- **Network handler idle %** — < 30% = NIC bound.
- **Log flush latency** — disk bottleneck signal.
- **Bytes in/out per broker** — check balance across stackie1/2/3.

### 1.4 Resource saturation (per node)
- CPU %, NIC util (Mbps), disk write IOPS + latency (`iostat -x 1`), page cache hit ratio.
- JVM heap usage, GC pause time per broker.

### 1.5 Durability / correctness
- **Message loss** — produced count vs consumed count (per-vehicle sequence IDs).
- **Duplicates** — depends on `acks` + `enable.idempotence`.
- **Ordering per key** — `vehicle_id` as key → per-vehicle order preserved?

### 1.6 Failure / resilience
- Kill 1 broker mid-test → latency spike, lag recovery time, leader election time.
- Network partition test (optional, use `tc` / `iptables`).

### 1.7 Test variables to sweep
- Emit rate per vehicle: 1, 2, 5, 10 Hz.
- Producer config: `batch.size`, `linger.ms`, `compression.type` (zstd default), `acks` (1 vs all).
- Payload size (UFMS protobuf — measure bytes/msg first).
- Consumer count (parallelism vs 12 partitions).

### 1.8 Tools
- `kafka-producer-perf-test.sh` — built-in baseline (`bench_kafka.py --mode perf`).
- `kafka-consumer-perf-test.sh` — consumer side.
- `bench_kafka.py --mode realistic` — real `gps_raw` data via Doris SSCursor streaming.
- `bench_kafka.py --mode sweep` — automated multi-rate sweep across small/medium/large slices.
- JMX exporter + Prometheus + Grafana — broker internals.

### 1.9 Pass criteria
3000 vehicles × 1 Hz = 3000 msg/s sustained 1 hour with:
- p99 end-to-end latency < 500 ms
- consumer lag < 1000 msgs steady-state
- 0 under-replicated partitions
- 0 message loss
- 0 ISR shrinks

---

## Part 2 — Kafka + Spark Structured Streaming Benchmark

Layer on top of Part 1. Run while Kafka producer load is active.

### 2.1 End-to-end pipeline latency (headline metric)
- **Event-time → sink latency** — UFMS `datetime` field → row in Doris sink (`ufms.anomalies_online_spark` etc). p50/p95/p99.
- **Processing latency** — Kafka offset committed → micro-batch output written.
- **Ingestion latency** — Kafka append ts → Spark reads it (`currentOffset` lag).
- Decompose into: Kafka read time, transform time, write time, commit time.

### 2.2 Spark Structured Streaming internals (per query)
Pull via `StreamingQueryListener` or Spark UI Streaming tab:
- **`inputRowsPerSecond`** — must match producer rate, else falling behind.
- **`processedRowsPerSecond`** — must ≥ input rate for steady state.
- **`batchDuration` ms** — p50/p95/p99 per micro-batch.
- **`triggerExecution`** — total trigger time.
- **`addBatch`** — sink write time.
- **`getOffset` / `getBatch`** — Kafka source read time.
- **`numInputRows`** per batch — batch size distribution.
- **Backlog** = `inputRows - processedRows` cumulative.

### 2.3 Kafka source lag (consumer side from Spark)
- **`kafkaConsumer.pollTimeoutMs`** hits → fetch starved.
- **`offsetLag`** per partition (latest offset − committed offset).
- Per-executor partition assignment skew (12 partitions / N executors).
- `maxOffsetsPerTrigger` saturation — if hit every batch → throttled.

### 2.4 Checkpoint + state store
- **Checkpoint write latency** to RustFS S3 or HDFS.
- **State store size** (stateful ops: windows, dedup, sessionization).
- **`stateOperators.numRowsTotal`** + `numRowsUpdated` per batch.
- **`commitBatch`** time (idempotent sink commits).
- RocksDB metrics if enabled: compaction time, memtable hit ratio.

### 2.5 Watermark + late events
- **Watermark lag** — `eventTime.watermark` vs wall clock.
- **Dropped late records** count (`numRowsDroppedByWatermark`).
- Out-of-order rate (event_ts vs ingest_ts).

### 2.6 Resource saturation on Spark workers
Per executor on stackie1/2/3:
- CPU %, executor task time vs idle time.
- JVM heap, GC time per batch, OOMs.
- Shuffle read/write bytes (repartitioning by vehicle).
- Network I/O (Kafka pull + Doris push).
- Disk I/O if spilling.

### 2.7 Sink write throughput (Doris)
- **Connector write latency** — `doris_write_ms` per batch (Spark Doris connector, FE→BE 307 redirect).
- **Rows/sec written** — `doris_write_rps` per batch.
- **Write errors** — `doris_write_errors` count (connector retries up to 3).
- **Rows confirmed in sink** — `rows_to_doris_total` vs `produced` count (correctness).
- Backpressure: sink slow → `doris_write_ms` grows → `batch_duration_ms` grows → consumer lag builds.

### 2.8 Backpressure + stability
- **Trigger interval honored?** — if `processingTime=1s` but batches take 3s → falling behind.
- **Spill-to-disk events** in shuffle.
- **Executor OOM / retries / blacklist**.
- **Job restart count** during run.
- Memory pressure on driver (offset tracking).

### 2.9 Correctness
- **Exactly-once verification** — Doris row count == produced count (after idempotent sink + checkpoint).
- **Duplicate count** in sink (group by msg seq).
- **Missing offsets** — gaps in Kafka offsets vs consumed.

### 2.10 Scalability sweep
- Spark executors: 1, 3, 6, 12 (match partition count).
- `maxOffsetsPerTrigger`: unlimited vs 10k vs 100k.
- Trigger mode: `ProcessingTime(1s)` vs `Continuous` vs default.
- Shuffle partitions: `spark.sql.shuffle.partitions` 200 (default) vs tuned.
- Parallel vehicle keys: 3000 keys spread across 12 partitions → key hash skew check.

### 2.11 Pass criteria for 3000 vehicles
- **Steady state**: `processedRowsPerSecond ≥ inputRowsPerSecond` for 1 hour.
- **Latency**: p99 end-to-end < 2s (Kafka append → Doris row).
- **Backlog**: not monotonically growing.
- **Checkpoint**: writes < trigger interval.
- **0 OOMs, 0 task failures, 0 query restarts**.

### 2.12 Tools
- `bench_spark.py` — main runner: `StreamingQueryListener` + `foreachBatch` latency instrumentation.
- Spark UI → Streaming tab (port 4040 / history server).
- `kafka-consumer-groups.sh --group bm-spark-<run_id> --describe` → lag from Kafka side.
- `4_angles.md` Angle A/B designs this comparison — align metric names to `bench_results` schema.

---

## Part 3 — Full End-to-End Benchmark: Producer → Kafka → Spark → Doris

Full pipeline benchmark measuring latency at every hop and confirming data integrity in Doris storage.

### 3.1 Architecture

```
producer/producer.py          ufms.telemetry              bench_spark.py               ufms.anomalies
  (SSCursor Doris→Kafka)  →  (12p, RF3, zstd)  →  (Spark Structured Streaming)  →  (Doris connector)
                                                      21 cores, 3 workers
```

- **Producer**: `producer/producer.py` — reads `stackie.gps_raw` via SSCursor (streaming, no in-memory load), produces JSON with `emit_t` (wall-clock timestamp at produce time) as key `vehicle`.
- **Kafka**: `ufms.telemetry`, 12 partitions, RF=3, zstd. FE redirect (307) from stackie1:8030 to BE on stackie2/3.
- **Spark**: `bench_spark.py`, `startingOffsets=latest`, `foreachBatch` sink, 10s trigger default. 21 cores (3 × 7).
- **Doris sink**: Spark Doris connector (`format("doris")`), writes to `ufms.anomalies`. Pre-installed `spark-doris-connector` JAR on cluster. FE→BE redirect handled internally by connector.

### 3.2 Latency breakdown measured

| Metric | Definition | Measured in |
|--------|-----------|-------------|
| `spark_lat_p50/p95/p99_ms` | `emit_t` → `foreachBatch` entry | `write_batch` in `bench_spark.py` |
| `e2e_lat_p50/p95/p99_ms` | `emit_t` → after Doris connector `.save()` returns | `write_batch` in `bench_spark.py` |
| `doris_write_ms` | Spark connector `.save()` duration per batch | `write_batch` in `bench_spark.py` |
| `doris_write_rps` | `batch_rows / doris_write_ms` | derived |
| `batch_duration_ms` | Full micro-batch wall time incl. Doris write | `StreamingQueryListener` |
| `add_batch_ms` | Spark engine execution time (excl. scheduling) | `StreamingQueryListener` |
| `get_batch_ms` | Kafka source read time | `StreamingQueryListener` |
| `consumer_lag` | Sum of partition lags at batch end | `kafka-consumer-groups.sh` polled per batch |

### 3.3 Data slices (all real `stackie.gps_raw`)

| Slice | Filter | Rows | Vehicles |
|-------|--------|------|----------|
| small | `event_date='2025-06-20'`, 5 vehicles | ~86k | 5 |
| medium | `2025-06-16..2025-06-22`, 50 vehicles | ~1.78M | 50 |
| large | `2025-06-01..2025-06-30`, all vehicles | ~224M | 2,715 |

Large slice uses `--max-rows` cap (e.g. 5M) to avoid Doris sort OOM; medium/small use `ORDER BY datetime`.

### 3.4 Benchmark commands

```bash
# Smoke test (small slice, 1k rps, 60s, Doris sink, all 21 cores)
uv run python bm_kafka_spark/bench_spark.py \
    --slice small --rate 1000 --duration 60 \
    --run-id sp_e2e_small_1k --max-cores 21 --trigger-s 10

# Medium slice at 3k / 10k / 20k rps (main thesis runs)
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 120 \
    --run-id sp_e2e_medium_3k --max-cores 21

uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --run-id sp_e2e_medium_10k --max-cores 21

uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --run-id sp_e2e_medium_20k --max-cores 21

# No-sink mode (throughput only, no Doris write)
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --run-id sp_nosink_medium_10k --max-cores 21 --no-doris-sink
```

### 3.5 Per-batch CSV columns (results/spark/<run_id>/batches.csv)

```
run_id, batch_id, ts,
input_rows, input_rps, processed_rps,
batch_duration_ms, trigger_exec_ms, add_batch_ms, get_batch_ms, latency_get_offset_ms,
consumer_lag, kafka_bytes_read_mb,
spark_lat_p50_ms, spark_lat_p95_ms, spark_lat_p99_ms, spark_lat_max_ms,
e2e_lat_p50_ms, e2e_lat_p95_ms, e2e_lat_p99_ms, e2e_lat_max_ms,
doris_write_ms, doris_write_rps, doris_write_errors, rows_to_doris,
dropped_rows, state_rows, watermark, lat_samples
```

### 3.6 Summary CSV columns (results/spark/<run_id>/summary.csv)

```
run_id, ts, n_batches,
avg_input_rps, avg_processed_rps,
batch_dur_p50_ms, batch_dur_p99_ms,
add_batch_p50_ms, add_batch_p99_ms,
spark_lat_p50_ms, spark_lat_p99_ms,
e2e_lat_p50_ms, e2e_lat_p99_ms,
doris_write_p50_ms, doris_write_p99_ms,
doris_write_errors_total, rows_to_doris_total,
max_lag, dropped_rows_total,
slice, rate, trigger_s, max_offsets, max_cores
```

### 3.7 Pass criteria

- `doris_write_errors_total = 0`
- `rows_to_doris_total ≥ produced × 0.99` (≥ 99% delivery confirmed in Doris)
- `e2e_lat_p99_ms < 30,000` ms at 3k rps (Kafka+Spark+Doris write, 10s trigger → ~10s batches)
- `consumer_lag = 0` at all rates tested
- `dropped_rows_total = 0`
- `doris_write_rps > input_rps` (Doris write keeps up with Spark output)

### 3.8 Known constraints

- **Doris stream load redirect**: FE (stackie1:8030) returns 307 → BE (stackie2/3:8040). Spark Doris connector handles this internally. HTTP stream load path (`_doris_stream_load`) also supported but requires manual redirect + `Expect: 100-continue` header.
- **In-process Doris streaming**: SSCursor from Python driver caps at ~900 rps (Doris→Python→Kafka bottleneck). For higher rates (3k–20k), use `producer/producer.py` subprocess.
- **Large slice ORDER BY**: `vehicle_limit=None` + `ORDER BY datetime` on 224M rows OOMs Doris BE (14GB limit). Use `--max-rows` cap or remove ORDER BY for full-table scans.
- **21 cores not divisible by 2**: Spark warns `1 core not allocated`. Use `--max-cores 20` if strict alignment needed.

---

## Run sequence recommendation (updated)

1. **Baseline Kafka** — `bench_kafka.py --mode perf` at 10k, 50k, unlimited rps. Establishes raw cluster ceiling.
2. **Realistic Kafka** — `bench_kafka.py --mode realistic --slice large --max-rows 5000000`. Measures real Doris→Kafka pipeline rate (~900 rps constraint).
3. **Spark no-sink sweep** — `bench_spark.py --no-doris-sink` at 3k/10k/20k rps. Isolates Kafka→Spark throughput + latency.
4. **Full e2e sweep** — `bench_spark.py` (with Doris sink) at 3k/10k/20k rps. Adds Doris write metrics to Step 3.
5. **Correctness check** — compare `rows_to_doris_total` vs produced count. Query `ufms.anomalies` for run_id.
6. **Scalability sweep** — `bench_spark.py --mode sweep`. Varies cores, trigger interval, max offsets.
7. **Endurance** — best config × 1 hour at 3k rps (target: 3000 vehicles × 1 Hz). Verify pass criteria.
8. **Write summary** — `results/spark/*/summary.csv` → `ufms.bench_results` via stream load.

## Scripts

| Script | Purpose |
|--------|---------|
| `bm_kafka_spark/bench_kafka.py` | Part 1: Kafka-only benchmark (perf / realistic / sweep modes) |
| `bm_kafka_spark/bench_spark.py` | Parts 2+3: Spark streaming + Doris sink benchmark |
| `bm_kafka_spark/smoke_test.py` | Quick end-to-end sanity check |
| `producer/producer.py` | Subprocess producer: Doris SSCursor → Kafka at controlled rps |

## Sink targets

- Per-row GPS output → `ufms.anomalies` (vehicle, ts, kind, detail, engine, run_id, speed, lat, lon, emit_t, sink_t)
- Bench run summaries → `ufms.bench_results`
