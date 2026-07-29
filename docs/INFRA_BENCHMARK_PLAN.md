# INFRASTRUCTURE BENCHMARK PLAN — DATN Thesis

**Scope**: stress-test the production-grade streaming infrastructure (Kafka, Spark Structured Streaming, PyFlink DataStream, Doris sink) under realistic UFMS bus GPS workload. Separate from the algorithm-accuracy benchmark. Drives evaluation chapter sections on *Kafka Cluster Capacity*, *Engine Throughput*, *End-to-End Latency*, *Sink Throughput*, *Steady-State Stability*, and *Robustness*.

**Author**: Phan Quốc Khải (solo).
**Cluster**: stackie1, stackie2, stackie3.
**Companion docs**: `4_angles.md` (original 4-angle design), `bm_kafka_spark/benchmark_kafka_spark_plan.md` (predecessor, Kafka+Spark only — to be merged into this plan).

---

## 0. How to use this file

1. This file is the operational manual for infrastructure benchmark work.
2. **Per-run protocol** in §10 is the contract. Every run must follow it to be valid.
3. **Checkpoint after every layer** (Kafka, Spark, Flink, Doris, e2e) — not every run.
4. Cluster mutations (topic rebuild, BE compaction, killing services): user confirmation in chat. Document command; do not auto-run.

---

## 1. Goals

Defensible answers to four operational questions:

| Q | Audience | Metric |
|---|---|---|
| Q1 — *What is the raw capacity of each layer in isolation?* | reviewer | Kafka msg/s ceiling, Spark exec rec/s, Flink op rec/s, Doris row/s sink |
| Q2 — *What is the end-to-end latency for the production workload?* | dispatcher | p50 / p95 / p99 `event_t → sink_t` at 3000 vehicles × 1 Hz |
| Q3 — *Where does the pipeline break under stress?* | ops | saturation rate per layer, lag-growth curve, failure mode |
| Q4 — *How fast does the pipeline recover from a node loss?* | ops | time-to-zero-lag after killing one TM / executor / broker |

**Non-goals**: comparing to non-deployed engines (no Storm / Beam / Heron). Cloud cost analysis (note as future work).

---

## 2. Workload definition

### 2.1 Reference workload (production target)

- **Source**: HCMC public bus fleet — 3000 vehicles, GPS update every 1 s.
- **Steady-state rate**: 3000 events/s.
- **Burst rate** (rush hour, multi-Hz updates): 15000 events/s.
- **Event payload**: JSON, ~300 bytes after gzip. Fields per `producer/producer.py`.
- **Key**: `vehicle` (3000-cardinality) — partition-locality for stateful operators.
- **Daily volume**: ~9.2 M events/day (~2350 active vehicles), per `docs/idea6_topk_routes.md`.
  The earlier "3000 × 86400 = 259.2 M/day" figure assumed a 1 Hz report rate and is wrong:
  `gps_raw` holds 1.002 B rows for Jan 2 – Jun 25 2025 in total, so 259 M/day is off by ~45×.
  Vehicles report every ~10 s (dense band) to ~30 s (sparse band) while in service.

### 2.2 Repeatable slices (from Doris `stackie.gps_raw`)

| Slice | Filter | Rows | Use |
|---|---|---|---|
| small | `event_date='2025-06-20'`, 5 vehicles | ~86 K | smoke + 1-shot debugging |
| medium | `2025-06-16..22`, 50 vehicles | 1,095,348 | headline run, all sweeps |
| large | `event_date BETWEEN '2025-06-01' AND '2025-06-30'` | ~30 M+ | saturation + sustained 1-hour runs |

CSV pre-export for medium (`/data/medium.csv`) avoids Doris SSCursor variance during benchmarks.

### 2.3 Workload modes

| Mode | Producer behaviour | Used for |
|---|---|---|
| `historical-replay` | iterate slice rows, emit at `--rate-rps` | accuracy + throughput |
| `live-rate` | iterate slice, sleep so emit_t mirrors `datetime` deltas | true e2e latency (event_t ≈ now) |
| `burst` | sustained at R rps, then 2× burst for 30 s, then back | backpressure recovery |
| `late-events` | inject 5% events with exponential delay (mean 30 s, cap 120 s) | watermark recall (Angle 2) |
| `synthetic-perf` | `kafka-producer-perf-test.sh` with 300 B random payload | raw Kafka ceiling |

---

## 3. Layer 1 — Kafka cluster benchmark

### 3.1 What we measure

1. **Throughput** — produced + consumed msg/s, MB/s, per-partition skew.
2. **Latency** — producer send→ack p50/p95/p99/p999; consumer poll→deliver.
3. **Broker health** — JMX: request handler idle %, network idle %, ISR shrinks, under-replicated partitions, log flush latency.
4. **Resource** — CPU%, NIC Mbps, disk write IOPS + latency, page cache hit ratio.
5. **Durability** — produced == consumed (per-vehicle sequence numbers), zero loss, zero ISR shrinks.
6. **Recovery** — leader election time after broker kill.

### 3.2 Tests

| Test ID | Command (root: `bm_kafka_spark/`) | Purpose |
|---|---|---|
| K1-raw | `bench_kafka.py --mode perf --rate 0 --duration 60` | absolute synthetic ceiling |
| K2-rate-sweep | `--mode perf --rate {3k,10k,50k,100k} --duration 60` | producer-side scaling |
| K3-payload | `--mode perf --rate 100k --duration 60 --record-size {300,1000,5000}` | bytes-per-msg sensitivity |
| K4-realistic | `--mode realistic --slice medium --rate {3k,10k,30k,0}` | real JSON ceiling, find sat |
| K5-acks | `--acks {1,all} --rate 30k` | durability cost |
| K6-compression | `--compression {none,zstd,lz4,snappy} --rate 30k` | network vs CPU |
| K7-partitions | recreate topic with {4, 12, 24, 48} partitions; same producer | partition count effect |
| K8-broker-kill | start `K4` at 10k, after 60 s `kill -9` broker on stackie2 | recovery time |
| K9-ISR | `K4` at 30k while running `tc netem delay 200ms` on stackie3 | network-degraded ISR |

### 3.3 Variables to sweep

| Variable | Values | Default |
|---|---|---|
| rate (rps) | 3k, 10k, 30k, 50k, 100k, unlimited | 30k |
| payload | 300 B, 1 KB, 5 KB | 300 B |
| acks | 1, all | 1 |
| compression | zstd, none, lz4 | zstd |
| partitions | 4, 12, 24, 48 | 12 |
| consumers | 1, 6, 12, 24 | 12 |

### 3.4 Metrics collection

- `kafka-producer-perf-test.sh` stdout → CSV (records sent, rps, MB/s, avg+max latency, p50/p95/p99/p999).
- `kafka-consumer-perf-test.sh` stdout for consumer side.
- JMX exporter on each broker on port 7071 → Prometheus scrape every 5 s.
  - Mandatory mbeans: `kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec`, `BytesIn/OutPerSec`, `kafka.network:type=RequestMetrics`, `kafka.controller:type=KafkaController,name=ActiveControllerCount`, `kafka.server:type=ReplicaManager,name=UnderReplicatedPartitions`.
- `node_exporter` on each node (CPU, NIC, disk).
- `kafka-consumer-groups.sh --describe` every 5 s for per-partition lag.

### 3.5 Pass criteria (3000 veh × 1 Hz target)

- producer p99 send-to-ack < 100 ms at 3000 rps for 1 hour
- consumer lag bounded (< 1000 msgs) steady-state
- 0 under-replicated partitions, 0 ISR shrinks
- 0 message loss (per-vehicle seq audit)
- per-broker bytes-in within 20% of average (no skew)

### 3.6 Reporting figures

| Fig | Title | Axes |
|---|---|---|
| K-fig-1 | Kafka cluster ceiling | bars: synthetic / realistic ceilings; markers: 3k target, 30k 10× target |
| K-fig-2 | Latency vs rate | p50/p95/p99 line per rate, log x |
| K-fig-3 | Acks + compression cost | grouped bars at 30k rate |
| K-fig-4 | Per-partition rate (skew) | violin / box across 12 partitions |
| K-fig-5 | Broker recovery curve | lag(t) before/during/after broker kill |

---

## 4. Layer 2 — Engine benchmark (Spark only)

**Note (2026-05-30)**: Flink benchmarks (FL1–FL7) removed from scope.
PyFlink's Beam runner exhibited JVM Metaspace OOM and instability under
the medium-slice workload; investigation cost exceeded benefit for a
Bachelor's thesis. Spark Structured Streaming is the sole distributed
engine benchmark. Python confluent-kafka baseline remains for comparison.

### 4.1 What we measure

1. **Input vs processed rate** per micro-batch — backpressure signal.
2. **Batch / window duration** vs trigger interval.
3. **State size** — `StateStoreMetrics`.
4. **Per-executor CPU + RAM** — Spark Executor UI.
5. **Recovery** — time from task failure → zero lag.

### 4.2 Spark Structured Streaming tests

| Test ID | Command (root: `bm_kafka_spark/`) | Purpose |
|---|---|---|
| SS1-throughput-nosink | `bench_spark.py --slice medium --rate {3k,10k,20k} --no-doris-sink --trigger-s 10` | engine processing ceiling absent sink |
| SS2-throughput-sink | same as SS1 but with Doris sink | full path |
| SS3-trigger | `--rate 10k --trigger-s {1,5,10,30}` | trigger interval vs latency |
| SS4-cores | `--rate 10k --max-cores {3,7,14,21}` | scaling within cluster |
| SS5-shuffle | `--rate 10k --conf spark.sql.shuffle.partitions={4,12,24}` | shuffle effect on stateful ops |
| SS6-watermark | `--rate 10k --watermark-s {0,15,30,60,120}` (Angle 2) | accuracy / latency knee |
| SS7-state-size | `--rate 10k --window-s {60,300,1800}` | state growth |
| SS8-executor-kill | start at 10k, kill executor on stackie3 at t=120s | recovery |

### 4.3 Variables (Spark)

| Variable | Values | Default |
|---|---|---|
| rate (rps) | 3k, 10k, 20k | 10k |
| parallelism | 4, 8, 12 | 12 |
| trigger interval | 1s, 5s, 10s, 30s | 10s |
| watermark slack | 0, 15, 30, 60, 120 s | 30 s |
| window size / slide | 60s/1s, 300s/10s, 1800s/60s | 300s/10s |
| sink mode | doris, no-sink | doris |

### 4.4 Metrics collection

- Spark `/metrics/json/` from driver UI (`stackie1:4040`) every 5 s.
- Spark per-batch metrics via `StreamingQueryListener` → CSV per run.
- `node_exporter` per node.

### 4.5 Pass criteria

- `processedRPS ≥ inputRPS` at 3 K, 10 K.
- 0 dropped events.
- failure recovery: zero-lag within 60 s after executor kill.

### 4.6 Reporting figures

| Fig | Title | Axes |
|---|---|---|
| E-fig-1 | Spark throughput vs rate (no-sink vs with-sink) | grouped bars |
| E-fig-2 | Trigger interval vs e2e p99 latency (Spark) | line, log y |
| E-fig-3 | Spark batch timeseries at 10 K | 4 panels: input/processed rps, batch ms, lag |
| E-fig-4 | Flink state backend comparison | bars per metric for heap vs RocksDB |
| E-fig-5 | Parallelism scaling | line per engine, rps vs par |
| E-fig-6 | Recovery curve | lag(t) for executor / TM kill |

---

## 5. Layer 3 — Doris sink benchmark

### 5.1 What we measure

1. **Stream Load throughput** — rows/s, MB/s per BE.
2. **Compaction backlog** — `SHOW COMPACTION` rows pending per tablet.
3. **Sink latency** — round-trip Stream Load POST → 200 OK.
4. **Query under write** — `SELECT … FROM topk_cells WHERE window_end >= NOW() - 60s` latency while writing.
5. **Schema change cost** — ALTER on a target table while ingesting (synthetic test).

### 5.2 Tests

| Test ID | Command | Purpose |
|---|---|---|
| D1-stream-load | `bench_doris.py --rows {10k,100k,1M,10M} --batch {500,5000,50000}` | sink ceiling |
| D2-concurrency | parallel Stream Load processes {1,3,12} writing to same table | contention |
| D3-table-model | same as D1 but {Aggregate, Unique, Duplicate} key models | model cost |
| D4-buckets | rebuild target table with {4, 12, 24} buckets | tablet count effect |
| D5-replication | replication_num {1, 2, 3} | durability cost |
| D6-compaction | run D1 at sustained 100k row/s for 30 min, observe compaction | backlog growth |
| D7-query | run `SELECT topk` queries while D1 sustained writes | read/write interference |
| D8-be-kill | start D1, kill `palo_be` on stackie3, observe failover | sink resilience |

### 5.3 Variables

| Variable | Values | Default |
|---|---|---|
| batch size (rows / load) | 500, 5000, 50000 | 5000 |
| concurrent loaders | 1, 3, 12 | 3 |
| replication | 1, 2, 3 | 2 |
| table model | Aggregate, Unique, Duplicate | Unique |
| buckets | 4, 12, 24 | 12 |

### 5.4 Metrics

- BE `/api/v2/health` + `/metrics` every 5 s.
- `SHOW DATA` per table for size growth.
- `SHOW COMPACTION` for backlog.
- `iostat -x 1` per BE for disk pressure.

### 5.5 Pass criteria

- Sustain ≥ 30 K rows/s sink without compaction backlog growth beyond 100 segments per tablet.
- Stream Load p99 < 500 ms at 5000-row batch.
- Concurrent SELECT p95 < 200 ms during 30 K rows/s write.

### 5.6 Reporting figures

| Fig | Title | Axes |
|---|---|---|
| D-fig-1 | Stream Load throughput by batch size | grouped bars rows/s |
| D-fig-2 | Concurrency scaling | line, loaders vs rows/s |
| D-fig-3 | Compaction backlog over 30 min | line, time vs pending segments |
| D-fig-4 | Read latency under write load | violin SELECT p50/p95/p99 |

---

## 6. Layer 4 — End-to-end pipeline benchmark

Composition of layers 1–3 — measures *user-visible* latency.

### 6.1 What we measure

`event_t → kafka_ingest_t → engine_process_t → doris_sink_t` decomposed into 3 hops.

- **hop-1**: `kafka_ingest_t - emit_t` — Kafka append latency
- **hop-2**: `engine_process_t - kafka_ingest_t` — engine processing (includes watermark wait)
- **hop-3**: `doris_sink_t - engine_process_t` — sink commit

Sum = end-to-end latency.

### 6.2 Tests

| Test ID | Command | Purpose |
|---|---|---|
| E2E1-baseline | producer `live-rate` mode at 3 K, Spark + Flink each | reference latency under target load |
| E2E2-rate-sweep | E2E1 at 3 K, 10 K, 30 K, sat | latency curve |
| E2E3-burst | `burst` mode 3 K → 6 K for 30 s | latency spike + recovery |
| E2E4-engine-compare | same workload, swap engine | Spark vs Flink direct compare |
| E2E5-1hr | E2E1 sustained for 1 hour | long-running steady state |
| E2E6-failure | E2E1 + kill TM at t=300s | latency hit during failover |

### 6.3 Metric capture

Each engine job embeds:

```python
out_row = {
    "emit_t":   payload["emit_t"],        # producer wall-clock
    "ingest_t": kafka_offset_ts,          # Kafka append ts
    "process_t": time.time(),             # engine wall-clock when window closed
    "sink_t":   doris_now_ts,             # Doris insert (from `CURRENT_TIMESTAMP`)
}
```

Doris table `ufms.e2e_latency`:

```sql
CREATE TABLE ufms.e2e_latency (
    run_id        VARCHAR(50),
    engine        VARCHAR(16),
    rate_rps      INT,
    emit_t        DATETIME(3),
    ingest_t      DATETIME(3),
    process_t     DATETIME(3),
    sink_t        DATETIME(3),
    hop1_ms       INT,
    hop2_ms       INT,
    hop3_ms       INT,
    e2e_ms        INT
) DUPLICATE KEY (run_id, engine)
  DISTRIBUTED BY HASH(run_id) BUCKETS 8;
```

Post-run query computes p50/p95/p99 per `(run_id, hop)`.

### 6.4 Pass criteria

- e2e p99 < 2 s at 3 K rps for both engines.
- e2e p99 < 5 s at 10 K rps for both engines.
- 1-hour run: no monotonic latency drift, no lag growth.
- After failure: zero-lag in < 60 s, no events dropped.

### 6.5 Reporting figures

| Fig | Title | Axes |
|---|---|---|
| 2E-fig-1 | E2E latency decomposition | stacked bar, 3 hops per rate per engine |
| 2E-fig-2 | E2E p99 vs rate | line per engine, log x |
| 2E-fig-3 | Burst recovery | latency p99 timeseries 30 s burst |
| 2E-fig-4 | 1-hour stability | 4-panel timeseries (input, processed, lag, latency) |
| 2E-fig-5 | Failure recovery | latency + lag timeseries during TM kill |

---

## 7. Robustness scenarios (cross-layer)

| Scenario ID | Setup | Question |
|---|---|---|
| R1-broker-kill | E2E baseline + kill broker on stackie2 at t=300s | how long until lag returns to 0? do events get lost? |
| R2-tm-kill | E2E baseline (Flink) + kill TM on stackie3 at t=300s | checkpoint restart time, state correctness |
| R3-executor-kill | E2E baseline (Spark) + kill executor at t=300s | task rescheduling time |
| R4-be-kill | E2E baseline + kill `palo_be` on stackie3 | sink failover, write retry behaviour |
| R5-net-partition | `iptables -A INPUT -s stackie3 -j DROP` for 30 s | split-brain risk, ISR + replication |
| R6-disk-full | fill `/opt/kafka/logs` to 95% via dd | Kafka behaviour at quota |
| R7-late-flood | 50% events injected late by 60 s | watermark + buffer overflow |
| R8-skew | 1 vehicle = 99% of mass | partition skew + state bloat |
| R9-cold-start | start producer before engine | how does engine catch up from offset 0? |
| R10-warm-restart | bounce engine cleanly, restart from checkpoint | offset commit + state restore time |

Each documented as failure-mode table: trigger, expected behaviour, observed behaviour, time-to-recover, data loss yes/no.

---

## 8. Metrics + collection infrastructure

### 8.1 Required services (already running on cluster — confirm Phase 0)

- **Prometheus** on stackie1:9090 with 15 s scrape interval.
- **node_exporter** on stackie1/2/3:9100.
- **JMX exporter** on Kafka brokers:7071, Spark driver:7072, Flink JM:7073.
- **Doris BE** metrics on stackie{1,2,3}:8040/metrics (already exposed).
- **Grafana** on stackie1:3000 with dashboards from `cluster/monitoring/dashboards/`.

If any missing, deploy via `cluster/monitoring.yml` (to be created).

### 8.2 Run-level metric storage

- Per-run CSV under `results/<layer>/<test_id>/<run_id>.csv`.
- Aggregated into `ufms.infra_bench_results` (new sink table — see §9).
- Prometheus snapshot exported per run via `promtool tsdb dump` → `results/<layer>/<test_id>/<run_id>.prom`.

### 8.3 Cluster baseline snapshot (must happen before any run)

`bench/baseline_snapshot.sh`:

- `uname -a`, `cat /proc/cpuinfo`, `free -m`, `df -h`, `ethtool eth0` per node
- `kafka-broker-api-versions.sh`
- `mysql -uroot -e 'SELECT @@version'` (Doris)
- `spark-submit --version`
- `$FLINK_HOME/bin/flink --version`
- save to `results/baseline_<date>.txt`

Run once per benchmark campaign. Cite in thesis as commit-pinned reference state.

---

## 9. Schema for infrastructure benchmark results

New Doris table (parallel to `bench_results`):

```sql
CREATE TABLE ufms.infra_bench_results (
    run_id              VARCHAR(50)  NOT NULL,
    layer               VARCHAR(16)  NOT NULL,  -- 'kafka','spark','flink','doris','e2e'
    test_id             VARCHAR(16)  NOT NULL,  -- 'K1-raw','SS1-throughput-nosink',...
    ts_start            BIGINT,                  -- epoch s
    ts_end              BIGINT,
    duration_s          INT,
    rate_target_rps     INT,
    rate_actual_rps     DOUBLE,
    msg_count           BIGINT,
    bytes_count         BIGINT,

    -- engine params
    engine              VARCHAR(16),
    parallelism         INT,
    trigger_s           DOUBLE,
    watermark_s         INT,
    state_backend       VARCHAR(16),

    -- kafka params
    partitions          INT,
    replication         INT,
    acks                VARCHAR(8),
    compression         VARCHAR(8),
    payload_b           INT,

    -- doris params
    batch_rows          INT,
    concurrent_loaders  INT,
    table_model         VARCHAR(16),
    buckets             INT,

    -- metrics
    p50_ms              DOUBLE,
    p95_ms              DOUBLE,
    p99_ms              DOUBLE,
    p999_ms             DOUBLE,
    throughput_rps      DOUBLE,
    consumer_lag_max    BIGINT,
    cpu_pct_avg         DOUBLE,
    cpu_pct_max         DOUBLE,
    rss_mb_avg          DOUBLE,
    rss_mb_max          DOUBLE,
    net_mbps_avg        DOUBLE,
    disk_io_mbps_avg    DOUBLE,
    state_size_mb       DOUBLE,
    checkpoint_ms       DOUBLE,
    recovery_s          DOUBLE,
    dropped_count       BIGINT,
    error_count         BIGINT,

    -- audit
    seed                BIGINT,
    commit_hash         VARCHAR(40),
    notes               VARCHAR(512)
) UNIQUE KEY (run_id, layer, test_id)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES (
    "replication_allocation" = "tag.location.default: 2",
    "light_schema_change"    = "true"
  );
```

Per-hop latency rows go to `ufms.e2e_latency` (§6.3).

---

## 10. Per-run protocol (mandatory contract)

Every infrastructure run follows these steps. Skipping any → run invalid → cannot publish.

1. **Pre-flight**
   - Confirm cluster baseline matches `results/baseline_<latest>.txt` (no node reboots since).
   - Confirm no other job is running on Spark master / Flink JM (`/jobs` empty).
   - Confirm Prometheus scrape healthy (`curl stackie1:9090/-/healthy` = 200).
2. **Clean state**
   - Drain Kafka topic for this run: `kafka-consumer-groups.sh --reset-offsets --to-earliest --execute --group bench_<run_id>`.
   - Truncate target Doris sink rows for `run_id`.
   - Clear engine state dir (Flink `state.checkpoints.dir`, Spark `--conf spark.sql.streaming.checkpointLocation`).
3. **Warm-up**
   - Start engine job. Wait **60 s** for JIT + Python worker spawn + Kafka assignment.
   - Verify engine consuming (Spark batch_id > 0 / Flink task running).
4. **Run**
   - Start producer at target rate.
   - Steady-state duration: **5 min** for sweep cells, **30 min** for stability tests, **1 hour** for E2E5.
5. **Drain + measure**
   - Stop producer.
   - Wait until consumer lag = 0 (poll every 5 s, max 5 min).
   - Capture final state size, total emit count, total sink count.
6. **Stop**
   - Stop engine job cleanly (so checkpoint commits).
   - Capture last metrics snapshot.
7. **Insert**
   - Append row to `ufms.infra_bench_results` with all params + metrics + `seed` + `git rev-parse HEAD`.
   - Save per-run CSV + Prometheus snapshot under `results/<layer>/<test_id>/<run_id>/`.
8. **Repeat**
   - 3 repetitions per cell (vs 5 for accuracy — infra throughput has lower variance, save cluster time).
   - Reseed producer for each rep so JIT effects are amortised.

---

## 11. Test matrix (full sweep)

Cell count and rough time:

| Layer | Tests | Variables | Cells | Reps | Min/run | Cluster hours |
|---|---|---|---|---|---|---|
| Kafka | K1–K9 | rate × payload × acks × compression × partitions | 60 | 3 | 5 | 15 |
| Spark | SS1–SS8 | rate × trigger × cores × shuffle × wm × win × sink | 50 | 3 | 8 | 20 |
| Flink | FL1–FL7 | rate × par × backend × ckpt × wm | 35 | 3 | 8 | 14 |
| Doris | D1–D8 | batch × conc × model × buckets × repl | 35 | 3 | 6 | 10.5 |
| E2E | E2E1–E2E6 | rate × engine (Spark+Python) × mode × duration | 16 | 3 | 15 | 12 |
| Robust | R1–R10 (Flink-specific excluded) | scenario | 8 | 3 | 15 | 6 |
| **Total** | | | **~159** | | | **~58 hrs** |

**Flink excluded** — FL1–FL7 (35 cells, ~14h) removed 2026-05-30.
Spread over **2 weeks** at 4–5 hours/day cluster usage.

---

## 12. Files to build

| Path | Status | Purpose |
|---|---|---|
| `bm_kafka_spark/bench_kafka.py` | ✅ exists | Layer 1 driver |
| `bm_kafka_spark/bench_spark.py` | ✅ exists | Layer 2 (Spark) driver |
| `bm_kafka_spark/bench_flink.py` | ~~build~~ **REMOVED** | Flink excluded 2026-05-30 |
| `bm_kafka_spark/bench_doris.py` | ⬜ build | Layer 3 driver |
| `bm_kafka_spark/bench_e2e.py` | ⬜ build | Layer 4 orchestrator |
| `bm_kafka_spark/scenarios/r*.sh` | ⬜ build | one shell script per robustness scenario |
| `bench/baseline_snapshot.sh` | ⬜ build | §8.3 cluster snapshot |
| `bench/run_infra.sh` | ⬜ build | top-level orchestrator chaining layers |
| `bench/viz_infra.py` | ⬜ build | analogue of `viz_thesis.py` — pulls `infra_bench_results`, emits 22 PDFs |
| `cluster/monitoring/dashboards/*.json` | ⬜ build | Grafana JSON for Kafka / Spark / Flink / Doris |
| `sql/infra_ddl.sql` | ⬜ build | DDL for `infra_bench_results` + `e2e_latency` |

---

## 13. Reporting (figures + tables for thesis)

### 13.1 Figure budget

Map to thesis evaluation chapter sections:

| Section | Figures | Source CSVs |
|---|---|---|
| §7.2 Kafka Cluster Capacity | K-fig-1..5 (5) | `results/kafka/*` |
| §7.3 Engine Throughput | E-fig-1..6 (6) | `results/spark/*`, `results/flink/*` |
| §7.4 Sink Throughput | D-fig-1..4 (4) | `results/doris/*` |
| §7.5 End-to-End Latency | 2E-fig-1..5 (5) | `results/e2e/*` |
| §7.6 Robustness | R-fig-1..3 (3 — combine R1/R2/R3 into one panel each) | `results/robust/*` |
| **Total** | **22 figures** | |

Plus 6 tables (cluster spec, OFAT sweep matrix, pass-criteria scoreboard, failure-mode summary, per-engine resource usage, per-engine cost-per-million-events).

### 13.2 Pass-criteria scoreboard

Headline table for thesis defence — one row per layer:

| Layer | Target | Achieved | Pass? |
|---|---|---|---|
| Kafka | 3 K rps p99 < 100 ms 1 h | ... | ... |
| Spark | 10 K rps p99 < 2 s | ... | ... |
| Flink | 10 K rps p99 < 2 s | ... | ... |
| Doris | 30 K rows/s sustained | ... | ... |
| E2E | 3 K events/s p99 < 2 s | ... | ... |
| Recovery | TM kill → 0 lag in 60 s | ... | ... |

---

## 14. Risks + mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Cluster contention (other students) | M | invalid run | acquire weekly maintenance window |
| Prometheus loses scrape during long run | L | gap in metrics | tee CSV per layer in parallel |
| Doris BE OOM at 30 K rows/s sink | M | sink fails | pre-tune `mem_limit` per BE, monitor |
| 1 Gbps NIC saturation hides engine ceiling | M | misleading conclusion | report bandwidth utilisation per run, declare ceiling explicitly |
| Python producer too slow → cannot drive engine to sat | H | underrun rate | pre-export CSV slice, use 12-thread producer; consider Java perf-test for K-tests |
| Cold-cache vs warm-cache first run | M | bimodal latencies | always warm 60 s; report n=3 mean ± std |
| Flink Python worker checkpoint balloons | M | OOM | pickle sketch state to bytes; cap checkpoint size; document trade-off |
| Time skew between nodes | L | wrong latency | chrony NTP; log skew at run start |

---

## 15. Out of scope

- Comparing > 3 engines (no Storm / Heron / Beam).
- Cloud cost model in $ (note as future work).
- Multi-DC failover (only intra-LAN failure tested).
- Streaming SQL engines (no ksqlDB / Flink SQL — DataStream API only).
- Tiered storage / Kafka cold tier.
- HTTP/2 producer optimization.
- TLS / SASL benchmark (cluster uses PLAINTEXT internal).
- BE compaction tuning beyond defaults.

---

## 16. References (for thesis chapter — also goes in `refs/thesis.bib`)

- Chintapalli et al. 2016 — *Benchmarking Streaming Computation Engines* (Yahoo, DEBS) → Storm/Flink/Spark comparison precedent.
- Karimov et al. 2018 — *Benchmarking Distributed Stream Data Processing Systems* (ICDE) → Berlin Streaming Benchmark, metric methodology.
- Lopez et al. 2016 — *Performance evaluation of open source data stream processing systems* (DEBS) → 3-engine comparison + JMX practices.
- Apache Kafka docs §benchmarking → `kafka-producer-perf-test.sh` semantics.
- Apache Flink docs §monitoring REST → metric extraction reference.
- Apache Spark Structured Streaming Programming Guide → batch metric extraction.
- Apache Doris docs §Stream Load + §Compaction → sink + tablet behaviour.

---

## 17. Execution roadmap (interleaved with MASTER_PLAN)

| Master plan phase | Infra plan section | Status |
|---|---|---|
| 0 sanity | §8.3 baseline snapshot | done in `SESSION_*_phase0_sanity` |
| 1 oracle | — (algorithm side only) | done |
| 1.5 schema | §9 DDL `infra_bench_results` + `e2e_latency` | **TODO next session** |
| 2 accuracy sweeps | — (algorithm side) | partial (S1–S3 done) |
| 2.5 INFRA sweeps | §3 Kafka → §4 engines → §5 Doris → §6 e2e | **THIS PLAN** |
| 3 fairness | §10 protocol checklist applied retroactively | TODO |
| 4 robustness | §7 R1–R10 | TODO |
| 5 lit review | §16 references → `thesis.bib` | partial |
| 6 LaTeX | §13.1 figure budget → eval chapter | partial (accuracy figs done) |
| 7 polish | scoreboard §13.2 + threats | TODO |

---

## 18. Concrete next-session prompt

> Begin Phase 2.5 infrastructure benchmark per `INFRA_BENCHMARK_PLAN.md`. Start with §9 schema DDL (create `infra_bench_results` and `e2e_latency` tables on Doris), then §3 Kafka K1-raw + K4-realistic. Write checkpoint after Kafka layer complete.

---

## 19. Version log

| Date | Author | Change |
|---|---|---|
| 2026-05-30 | Claude (caveman) + user | initial draft |
| 2026-05-30 | Claude + user | Blockers I1–I5 closed (see §20) |

---

## 20. Blocker resolutions (2026-05-30)

| ID | Resolution |
|---|---|
| I1 | **Solo cluster** — no contention, schedule freely. |
| I2 | Prometheus + Grafana + node_exporter installed but `systemctl stop`'d. Before each bench session: `sudo systemctl start prometheus grafana-server node-exporter` on stackie1/2/3. After session: stop again. Document in `bench/run_infra.sh` pre/post hooks. |
| I3 | `kafka-producer-perf-test.sh` (Java) confirmed at `/opt/kafka/bin/` on all 3 nodes. Use for K-tests above 50 K rps; Python `producer/producer.py` only for realistic-JSON tests. |
| I4 | Doris BE `mem_limit` — verify on Phase 0 sanity audit per session. See I6 below for measured values + revised recommendation. |
| I5 | **DONE** — chrony installed on all 3 nodes. stackie1 = local-stratum-8 server, stackie2/3 = clients syncing to stackie1. Offsets confirmed ~10–100 µs (well below 1 ms — sufficient for hop-latency math). External NTP **not reachable** from cluster (outbound UDP 123 sent, responses dropped at firewall). Absolute UTC drift is not measured but hop deltas (`ingest_t-emit_t`, etc.) are valid. Document this limitation in thesis §Threats to Validity. Config files: `/etc/chrony/chrony.conf` (server: 6-line `local stratum 8` + 3 `allow` IPs; client: 3-line `server stackie1 iburst prefer`). |
| I6 | **DONE + APPLIED 2026-05-30**. Measured 15 GiB RAM/node (not 32 GB). Doris `be.conf` previously had no `mem_limit` (default `auto` ≈ 13.5 GiB cap). **Applied `mem_limit = 9G`** to `be.conf` on stackie2 + stackie3, restarted BEs via `sudo systemctl restart doris-be` (systemd auto-supervises — use systemctl, not `stop_be.sh`). Both BEs verified Alive. Backup files `be.conf.bak.20260530_*` retained for rollback. D-test pass criteria: 15 K rows/s baseline, 30 K rows/s stretch. |
| I7 | **DONE** — chrony configs checked into `cluster/chrony/server.conf` (stackie1) + `cluster/chrony/client.conf` (stackie2/3). Reproducible via `scp` + `sudo cp /etc/chrony/chrony.conf && systemctl restart chrony`. |

