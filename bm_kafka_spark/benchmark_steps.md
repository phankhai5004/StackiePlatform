# Benchmark Steps — Kafka + Spark (Thesis Run)

Dataset: `stackie.gps_raw` on Apache Doris.  
Cluster: 3-node KRaft Kafka (stackie1/2/3), Spark standalone master stackie1:7077.  
Topic: `ufms.telemetry` — 12 partitions, RF=3, zstd compression.

---

## Step 1 — Kafka Raw Throughput Baseline (synthetic payloads)

**Purpose:** Measure peak Kafka ingestion capacity without pipeline constraints.  
Uses `kafka-producer-perf-test.sh` with fixed-size synthetic payloads.

```bash
# Unlimited rate — shows absolute cluster ceiling
uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 1000000 --msg-size 300 --rate 0 --acks 1 \
    --run-id kf_perf_unlimited_300b

# Controlled at 10k rps
uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 1000000 --msg-size 300 --rate 10000 --acks 1 \
    --run-id kf_perf_10k_300b

# Controlled at 50k rps
uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 2000000 --msg-size 300 --rate 50000 --acks 1 \
    --run-id kf_perf_50k_300b
```

**Results:**

| Target rps | Actual rps | MB/s  | p50 lat | p99 lat | Under-replicated |
|-----------|-----------|-------|---------|---------|-----------------|
| unlimited | 120,729   | 34.54 | 45ms    | 839ms   | 0               |
| 50,000    | 49,963    | 14.29 | 14ms    | 43ms    | 0               |
| 10,000    | 9,998     | 2.86  | 14ms    | 35ms    | 0               |

Result files: `results/kafka/kf_perf_*.csv`

---

## Step 2 — Kafka Realistic Load: Large Slice (All Vehicles, Full June 2025)

**Purpose:** Measure end-to-end Doris→Kafka pipeline throughput using real UFMS GPS data.  
2,715 distinct vehicles, 224M rows in `stackie.gps_raw` (2025-06-01 to 2025-06-30).  
Streamed via SSCursor (no in-memory load). `max_rows=5_000_000` caps Doris scan to avoid sort OOM.

```bash
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 3000 --duration 120 \
    --max-rows 5000000 --run-id kf_large_3k_002
```

**Results:**

| Metric | Value |
|--------|-------|
| Actual rps | 847 |
| MB/s | 0.127 |
| Latency p50 | 84.5ms |
| Latency p99 | 170.2ms |
| Max consumer lag | 0 |
| Under-replicated partitions | 0 |

Note: ~900 rps ceiling is the Doris SSCursor → Python → Kafka in-process bottleneck.  
Kafka itself is not the constraint (see Step 1: 120k rps peak).

Result file: `results/kafka/kf_large_3k_002.csv`

---

## Step 3 — Kafka Realistic Load: Medium Slice (50 Vehicles, Jun 16–22)

**Purpose:** Validate sustained throughput with a bounded vehicle set and temporal ordering  
(ORDER BY datetime preserved for 50-vehicle subset — manageable Doris sort pressure).

```bash
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 10000 --duration 90 \
    --run-id kf_medium_10k_001
```

**Results:**

| Metric | Value |
|--------|-------|
| Vehicles | 50 |
| Actual rps | 931 |
| MB/s | 0.140 |
| Latency p50 | 63.1ms |
| Latency p99 | 160.4ms |
| Max consumer lag | 0 |
| Under-replicated partitions | 0 |

Result file: `results/kafka/kf_medium_10k_001.csv`

---

## Step 4 — Spark Structured Streaming: Medium Slice, Multi-Rate Sweep

**Purpose:** Measure Spark Structured Streaming throughput, batch duration, and consumer lag  
under realistic UFMS GPS data at 3k / 10k / 20k rps.

Producer runs as subprocess (`producer/producer.py`) using SSCursor for memory-safe streaming  
from Doris. Spark reads from Kafka with `startingOffsets=latest`, 10s trigger, 6 cores, no Doris sink.

```bash
# 3,000 rps
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 120 \
    --run-id sp_medium_3k_001 --no-doris-sink

# 10,000 rps
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --run-id sp_medium_10k_001 --no-doris-sink

# 20,000 rps
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --run-id sp_medium_20k_001 --no-doris-sink
```

**Results:**

| Producer rate | Avg input rps | Avg processed rps | Batch dur p50 | Max lag | Dropped rows |
|--------------|--------------|-------------------|--------------|---------|-------------|
| 3,000 rps    | 5,965        | 46,957            | 1,093ms      | 0       | 0           |
| 10,000 rps   | 19,879       | 75,083            | 2,475ms      | 0       | 0           |
| 20,000 rps   | 35,591       | 68,141            | 4,439ms      | 0       | 0           |

Spark processing capacity (68–75k rps) consistently exceeds ingestion at all load levels.  
Zero consumer lag and zero dropped rows across all runs.

Result files: `results/spark/sp_medium_*/summary.csv` and `batches.csv`

---

## Step 5 — End-to-End Correctness Check

**Purpose:** Verify no message loss and schema integrity across the pipeline.

Run smoke test with small Doris slice (5 vehicles, 2025-06-20):

```bash
uv run python bm_kafka_spark/smoke_test.py --msgs 1000 --rate 500
```

Checks:
1. Kafka cluster health: 12 partitions, 0 under-replicated
2. Produce from Doris → `ufms.telemetry`
3. Consume and count (expect ≥99% delivery)
4. Spark batch read: parse JSON schema, count rows

---

## Key Findings

| System | Metric | Value |
|--------|--------|-------|
| Kafka (raw) | Peak throughput | 120,729 msg/s / 34.5 MB/s |
| Kafka (raw) | p99 latency @ 50k rps | 43ms |
| Kafka (real data) | Doris→Kafka pipeline rate | ~900 msg/s |
| Kafka (real data) | p99 e2e latency | 160–170ms |
| Spark Streaming | Max processed rps | ~96k rps (batch 11, 10k run) |
| Spark Streaming | Batch duration p50 @ 20k rps | 4,439ms |
| Spark Streaming | Consumer lag (all runs) | 0 |
| Spark Streaming | Dropped rows (all runs) | 0 |

## Files

```
bm_kafka_spark/
  bench_kafka.py      # Step 1–3 runner
  bench_spark.py      # Step 4 runner
  smoke_test.py       # Step 5

producer/
  producer.py         # Subprocess producer: Doris SSCursor → Kafka

results/
  kafka/              # Per-run CSV (kf_*.csv) + perf tool text output
  spark/              # Per-run directory: batches.csv + summary.csv
```
