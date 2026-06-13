# 4 thesis angles — cluster benchmark spec

Target architecture (production-grade):

```
Apache Doris 4.1.0 (warehouse — already populated with UFMS history)
        │
        ▼  (replay producer: SELECT … from Doris → Kafka at controlled rate)
   Kafka cluster (3 brokers, KRaft)        ← stream backbone for benchmarks
        │
        ▼
 Streaming engine
    A) PySpark Structured Streaming (Python, Spark 3.5.x)
    B) PyFlink DataStream API (Python, Flink 1.20.x)              ← Python-vs-Python comparison
    C) Python + confluent-kafka                                    ← lightweight baseline
        │           │
   alerts/         features
   detections      (shared state, keyed by vehicle)
        │           │
        ▼           ▼
   Doris 4.1.0 sink tables (`ufms.anomalies`, `ufms.features`, …)
        │
        ▼
   Grafana / BI / downstream consumers
```

**In scope for engine comparison**: PySpark Structured Streaming, PyFlink DataStream, Python+confluent-kafka baseline.
**Out of scope (intentionally removed)**: DuckDB, TimescaleDB, Multiproc — they live outside this pipeline.

---

## Cluster topology (3 servers)

Assumptions: 3× commodity nodes (s1, s2, s3) on a 1 Gbps LAN. Each ≥ 16 vCPU, 32 GB RAM, 500 GB SSD. Ubuntu 22.04, Docker 24+.

| Service | s1 | s2 | s3 | Ports |
|---|---|---|---|---|
| Kafka broker (KRaft controller+broker) | broker 1 | broker 2 | broker 3 | 9092, 9093 |
| Spark master / Flink JobManager | active | standby | — | 7077 / 8081 |
| Spark worker / Flink TaskManager | yes | yes | yes | 8081 |
| Doris 4.1.0 FE | leader | follower | observer | 8030 (HTTP), 9030 (MySQL) |
| Doris 4.1.0 BE | yes | yes | yes | 9050 (heartbeat), 9060 (BRPC) |
| Replay producer (Doris → Kafka) | yes | — | — | — |
| Prometheus + Grafana (metrics) | yes | — | — | 9090, 3000 |

Topic spec: `ufms.telemetry` — 12 partitions, replication 3, compression zstd, retention 7 days.

Sink tables (Doris 4.1.0):
- `ufms.anomalies` — Aggregate model, keys `(vehicle, ts)`, value cols include `kind`, `detail`, `speed`, `lat`, `lon`
- `ufms.features` — Unique key model, keys `(vehicle, ts)`, value cols are the shared feature columns
- `ufms.eta_pred`, `ufms.driver_score` — per-consumer sinks for Angle 3

---

## Common dataset

Source-of-truth is the existing Doris table holding UFMS history (assumed schema mirrors local parquet: `vehicle, datetime, speed, lon, lat, heading, ignition, aircon, door_up, door_down, sos, working`). All benchmark data is **streamed out of Doris** — no parquet files used at run time.

Recommended slices for repeatability (materialised views or `SELECT` filters):

| Slice | Filter | Rows |
|---|---|---|
| `slice_small`  | 5 vehicles, 1 day (`event_date='2025-06-20'`)   | ~86 K |
| `slice_medium` | 50 vehicles, 7 days (`'2025-06-16'..'2025-06-22'`) | ~1.78 M |
| `slice_large`  | full month (`event_date BETWEEN '2025-06-01' AND '2025-06-30'`) | ~30 M+ |

### Replay producer (Doris → Kafka)
- Python producer using `mysql-connector-python` on port 9030.
- Reads chosen slice with `SELECT … ORDER BY datetime` (or `vehicle, datetime` for partition-key locality).
- Streams each row as a JSON message to topic `ufms.telemetry`.
- Records 3 timestamps per message: `event_t` (original `datetime`), `emit_t` (producer wall clock when sent), `ingest_t` (Kafka broker append timestamp).
- Configurable rate via `--rate-rps` flag. Bursty mode supported via `--burst-factor`.
- For Angle 2, an optional `--inject-lateness P,K` flag shuffles `emit_t` to simulate late GPS (probability P, mean delay K seconds).

---

## Common metrics

Captured for every run, exported to Prometheus + CSV under `results/<angle>/<engine>/<run_id>.csv`.

| Metric | How |
|---|---|
| ingest_rate (msg/s) | producer counter |
| consumer_lag | Kafka admin API (per partition) |
| processing_rate (rec/s) | engine task metric |
| end_to_end_p50/p95/p99 latency | `ingest_t → sink_t` per record, percentiled |
| anomalies_emitted | count rows in Doris |
| state_size_mb | Spark `StateStoreMetrics` / Flink `numRecordsInPerSecond` |
| cpu_pct, rss_mb | node-exporter per node |
| network_mbps | node-exporter |

---

# Angle 1 — Online (causal) vs Batch (hindsight) detection accuracy

## Goal
Quantify accuracy gap between causal online detection (streaming reality) and full-hindsight batch detection (theoretical upper bound), per anomaly kind.

## Why this matters
Streaming detection is constrained to *past* observations only. Stakeholders ask: "how accurate is your streaming pipeline compared to an offline gold standard?" This angle delivers the F1/precision/recall numbers needed to defend the streaming choice.

## Hypothesis
H1: Geometric anomalies (`speeding`, `gps_teleport`, `idle_engine_on`) achieve F1 ≥ 0.85 streaming.
H2: Statistical anomalies (`speed_zscore`, harsh accel/brake) lose ≥ 30 % F1 vs batch and require redesign.

## Setup
- Engines under test: **PySpark Structured Streaming**, **PyFlink DataStream**.
- Data: `slice_medium` replayed out of Doris into Kafka.
- Reference: single-process Python batch detector with centered windows reading the same Doris slice directly via `mysql-connector-python`. Output written to Doris table `ufms.anomalies_gt`.
- Stream source: Kafka `ufms.telemetry` (12 partitions, replication 3), populated by the replay producer.
- Sink: Doris tables `ufms.anomalies_online_<engine>` (one per engine).

## Procedure
1. Pre-populate Kafka by running replay producer in `--batch` mode (no rate limiting) over `slice_medium`.
2. Run reference batch detector against the Doris slice directly → write GT to `ufms.anomalies_gt`.
3. For each engine in {PySpark, PyFlink}:
   - PySpark: `spark-submit --master spark://s1:7077 jobs/pyspark/detector.py`. Event-time processing, causal windows only.
   - PyFlink: `flink run --python jobs/pyflink/detector.py`. Event-time processing, causal windows only.
   - Set parallelism = number of Kafka partitions (12).
   - Let it drain the topic, then stop on idle.
4. Read GT and online tables from Doris (single `JOIN` in MySQL client on port 9030) and compute precision/recall/F1 per `kind`, match window ±15 s same `vehicle`.
5. Repeat 5 runs per engine to capture variance.

## Variables to sweep
- Engine: PySpark | PyFlink
- Window size: 60 s, 120 s, 300 s (rolling speed z-score)
- Parallelism: 4, 8, 12

## Metrics
- precision, recall, F1 per anomaly kind
- mean / p95 detection latency (online_ts − gt_ts)
- per-engine throughput (rec/s)

## Success criteria
- All-anomaly F1 ≥ 0.70 on medium dataset, both engines.
- Geometric kinds (speeding, teleport, idle) F1 ≥ 0.90.
- Detection latency p95 ≤ 5 s end-to-end at parallelism 12.

## Artifacts
- `results/a1/<engine>/per_kind_metrics.csv`
- `figures/a1_pr_latency_<engine>.png`
- PySpark/PyFlink Web UI screenshots (showing event-time watermark progression)

## Risks & mitigations
- **Skew**: one vehicle gets all events → partition imbalance. Mitigation: key by `(vehicle, hour)`.
- **Late data confuses GT vs prediction**: clamp arrival jitter at producer to <100 ms for this angle (lateness studied in Angle 2).
- **Doris write contention**: use bulk Stream Load with 1 s batch flush, not per-row insert.

---

# Angle 2 — Watermark strategy under late GPS arrivals

## Goal
Measure how each engine's watermark API copes when 5–10 % of GPS events arrive late, varying the **slack** (max allowed lateness) parameter.

## Why this matters
Real fleet GPS exhibits heavy-tailed lateness (tunnels, cellular dropout). Choosing watermark slack `K` is the single biggest knob trading **recall** against **alert latency**. The thesis must produce the recall-vs-latency curve for the chosen engine.

## Hypothesis
H1: STRICT watermark (K=0) drops ≥ 30 % of late anomalies on both engines.
H2: BOUNDED(K=15 s) recovers ≥ 95 % recall at p95 latency < 8 s.
H3: PyFlink's per-operator watermark gives finer control; PySpark's stream-wide watermark forces a global trade-off.

## Setup
- Engines: PySpark Structured Streaming (`df.withWatermark`), PyFlink DataStream (`WatermarkStrategy.for_bounded_out_of_orderness`).
- Producer: replay from Doris with `--inject-lateness 0.05,30`. 5 % of events get exponential delay (mean 30 s, capped 120 s); others 0–2 s jitter. Random seed `42` for reproducibility.
- Data: `slice_medium` pulled from Doris.
- Oracle baseline: same slice, replayed without lateness, processed by the reference batch detector → reference set in `ufms.anomalies_oracle`.

## Procedure
1. Producer pre-loads Kafka with injected-lateness stream.
2. For each engine and each K in {0, 5, 15, 30, 60, 120} s:
   - Submit detection job with watermark slack = K.
   - For PySpark: `df.withWatermark("event_ts", f"{K} seconds")`. Late events handled via `allowed_lateness` on aggregation operators.
   - For PyFlink: `WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(K))` + `assign_timestamps_and_watermarks`. Tap late events via `OutputTag("late")` in a `ProcessFunction` → separate Doris table `ufms.late_events_<K>`.
3. After job completes, query Doris for: emitted anomalies, dropped events, side-output late events.
4. Compare to oracle reference set.

## Variables to sweep
- Slack `K` ∈ {0, 5, 15, 30, 60, 120} s
- Engine: PySpark | PyFlink
- Late-event proportion: 1 %, 5 %, 10 %, 20 % (recommended for sensitivity study)

## Metrics
- recall_vs_oracle = matched_anomalies / oracle_anomalies
- end_to_end p50/p95/p99 latency
- dropped_event_count
- state_size_mb (engines hold late buffer in state)

## Success criteria
- Plot **recall(K)** monotonically increases.
- Plot **latency(K)** also increases — show clear trade-off.
- Identify knee point (recommend K=15 s for 5 % lateness).

## Artifacts
- `results/a2/<engine>_slack_<K>.csv`
- `figures/a2_recall_vs_latency.png` (one curve per engine)
- side-output sample of late events for inspection

## Risks & mitigations
- **PySpark watermark only on agg**: pure detector (no aggregation) cannot drop late events. Workaround: wrap detector inside a 10 s tumbling-window aggregation, count anomalies per bucket. Document this limitation.
- **PyFlink watermark and parallelism**: parallel sources advance watermark independently → use `with_idleness` to handle idle partitions.
- **Clock skew between nodes**: enforce chrony/NTP, log clock skew per node.

---

# Angle 3 — Streaming feature store with state reuse

## Goal
Demonstrate that a single shared feature computation step, with results fanned out to multiple consumers (anomaly detector, ETA predictor, driver scorer), is significantly more efficient than per-consumer duplicated feature computation.

## Why this matters
Production fleets often run 5–15 downstream services off the same telemetry. Without a shared feature layer, every service re-runs the same rolling windows → wasted CPU, inconsistent values across services. This angle proves the case for a feature-store pattern at the streaming layer.

## Hypothesis
H1: Shared feature step reduces total CPU by ≥ 2× with 3 consumers; scales linearly to N×CPU with N consumers.
H2: PySpark and PyFlink both achieve the goal via different mechanisms — PySpark `applyInPandasWithState` + `foreachBatch` multi-sink; PyFlink `KeyedProcessFunction` + `OutputTag` side outputs.
H3: PyFlink keyed state + RocksDB backend handles large state better than PySpark state store under the same workload.

## Setup
- Three logical consumers:
  1. **Anomaly detector** — needs `accel_now`, `speed_now`, `idle_run_s`.
  2. **ETA predictor** — needs `speed_avg_60s`, `dist_km_total`.
  3. **Driver scorer** — needs `accel_sigma_30s`, `speeding_count`, `idle_total`.
- Each consumer writes its output to a separate Doris 4.1 table (`ufms.anomalies`, `ufms.eta_pred`, `ufms.driver_score`).
- Topology A — **duplicated**: three independent Python jobs read Kafka (separate consumer groups), each computes its own features. Comparison baseline.
- Topology B — **shared store**: one Python job computes features once. PySpark: `foreachBatch` writes to 3 sinks; PyFlink: 3 side outputs each going to its own DorisSink.

## Procedure
1. Deploy topology A: three parallel `spark-submit` / `flink run --python` jobs, each consuming same topic with separate consumer groups. Measure aggregate CPU, end-to-end latency.
2. Deploy topology B: one PySpark/PyFlink job with three consumer pipelines downstream of a shared feature operator. Measure same metrics.
3. Compare:
   - Total cluster CPU (sum across nodes)
   - End-to-end p95 latency per consumer
   - Doris write volumes (should be equal between topologies)
4. Add a 4th, 5th consumer to test linear scaling.

## Variables to sweep
- Number of consumers: 1, 3, 5, 10
- Engine: PySpark | PyFlink
- Feature complexity: light (3 features) vs heavy (10 features)

## Metrics
- cluster_cpu_seconds (sum across nodes during run)
- per-consumer p95 latency
- state_size_mb (PyFlink keyed state or PySpark `applyInPandasWithState`)
- record fan-out factor (features emitted vs anomalies emitted)

## Success criteria
- Shared topology ≥ 1.8× reduction in cluster CPU vs duplicated at 3 consumers.
- Same anomaly count emitted by both topologies (correctness).
- Linear or sub-linear CPU growth as consumer count rises (vs linear growth in duplicated).

## Artifacts
- `results/a3/topology_a.csv`, `results/a3/topology_b.csv`
- `figures/a3_cpu_vs_consumers.png`
- PySpark / PyFlink DAG visualisation showing shared operator branching

## Risks & mitigations
- **State backend choice in PyFlink** drives memory pressure: test both `HashMapStateBackend` and `EmbeddedRocksDBStateBackend`. Document the trade-off.
- **PySpark `cache()` is batch-only**: for true streaming, use `foreachBatch` + write multiple sinks. Document this difference vs PyFlink.

---

# Angle 4 — Engine cost / throughput / API ergonomics

## Goal
Side-by-side benchmark of PySpark Structured Streaming, PyFlink DataStream, and Python+confluent-kafka baseline on the same Kafka → detect → Doris pipeline.

## Why this matters
Three engines are realistic candidates for the production stack. Each has different operational cost, scaling profile, and developer ergonomics. The thesis must justify the chosen engine on hard numbers from the same workload.

## Hypothesis
H1: At small scale (≤ 100 K events), Python baseline matches PySpark/PyFlink because cluster coordination overhead dominates.
H2: Crossover where PySpark beats Python baseline is around 1 M events.
H3: PyFlink ≥ PySpark in throughput at ≥ 10 M events with same parallelism, since Flink avoids micro-batch overhead and has lower per-record processing cost when state is local (even accounting for Python worker serialization overhead shared by both engines).
H4: PyFlink saturates Kafka network bandwidth before CPU; PySpark saturates CPU before network due to micro-batch scheduling overhead.

## Setup
- Engines (all consume from Kafka, all sink to Doris 4.1 via Stream Load):
  - **Python baseline**: `confluent-kafka` consumer, asyncio batches, writes to Doris via HTTP Stream Load. Single process on s1.
  - **PySpark Structured Streaming**: 3 executors (1 per node), 4 cores each. KafkaSource → detector → Spark-Doris connector sink.
  - **PyFlink DataStream**: 3 TaskManagers, 4 slots each. KafkaSource → `KeyedProcessFunction` detector → Doris Flink Connector sink.
- Same detector logic shared across all three (common `detector.py` module). Same parallelism (12), same Kafka topic, same Doris sink tables.
- Producer feeds at multiple rates: 1 K, 10 K, 100 K, 1 M records/s.

## Procedure
1. Pre-warm Doris (create table, flush tablets).
2. For each engine:
   - Start the job, let it stabilise 60 s.
   - Producer pushes target volume.
   - Measure for 5 min steady state.
   - Stop job, capture metrics.
3. Increase producer rate until engine cannot keep up (consumer lag > 60 s) — record the saturation point.
4. Repeat each run 3× for variance.

## Variables to sweep
- Producer rate: 1 K, 10 K, 100 K, 1 M rec/s
- Engine parallelism: 4, 8, 12
- Event size: 200 B (current), 1 KB (with enriched payload)

## Metrics
- sustained_throughput (rec/s at zero lag)
- saturation_throughput (max rate before lag grows unbounded)
- end_to_end p50/p95/p99 latency
- cluster CPU + RAM per 1 M events (efficiency)
- $/M events (using cloud equivalent rates, e.g. AWS m6i.large at $0.0864/h)
- developer LOC for equivalent functionality (qualitative)

## Success criteria
- Identify per-engine saturation rate.
- Plot throughput-vs-latency Pareto curve.
- Report cost per million events for each engine at production load (~300 ev/s).

## Artifacts
- `results/a4/<engine>_<rate>.csv` (one per run)
- `figures/a4_pareto.png` (throughput × latency × $)
- API comparison table (LOC, expressivity, ops complexity)

## Risks & mitigations
- **Kafka becomes bottleneck before engine** at very high rates: bench Kafka itself first with `kafka-producer-perf-test.sh` to find producer ceiling on this hardware.
- **Doris write contention**: pre-create tablets, monitor BE compaction. Use Stream Load with batch interval matching engine micro-batch.
- **Network saturation**: 1 Gbps LAN → ~125 MB/s theoretical → at 1 KB record = 125 K rec/s ceiling regardless of engine. Document if reached.
- **Python worker serialization**: both PySpark and PyFlink serialize data to Python worker processes. Profile `arrow` batch mode in PySpark and `beam` runner mode in PyFlink to minimize this tax.

---

# How the 4 angles chain in defense narrative

```
Angle 4 (engine choice)
  └── pick engine that handles target rate
       │
       ▼
Angle 3 (feature store)
  └── design topology so many consumers share state
       │
       ▼
Angle 1 (detection quality)
  └── verify online detection matches batch reference
       │
       ▼
Angle 2 (late data)
  └── pick watermark slack to hit recall + latency SLA
```

One sentence each:
1. **Angle 1** — what online streaming costs in accuracy → answer "is streaming good enough"
2. **Angle 2** — how to recover that cost when GPS arrives late → answer "what about real-world late data"
3. **Angle 3** — how to scale to many consumers cheaply → answer "what if we add 5 more services"
4. **Angle 4** — which engine fits target throughput/cost → answer "why PyFlink/PySpark and not X"

---

# Reproducibility checklist (run on the 3-node cluster)

1. **Provision** s1/s2/s3 with Docker + JDK 17 + Python 3.10 + pip.
2. **Kafka**: `docker compose -f cluster/kafka.yml up -d` (3-broker KRaft); verify with `kafka-topics --bootstrap-server s1:9092 --list`.
3. **Doris 4.1.0**: deploy 1 FE + 3 BE via `cluster/doris.yml` OR confirm access to existing Doris 4.1.0 cluster. Create sink tables from `sql/ddl.sql` (Aggregate / Unique key models).
4. **Spark**: install Spark 3.5.x on all nodes + `pip install pyspark`. Start standalone master on s1, workers on s1/s2/s3. Verify with `spark-submit --version`.
5. **Flink**: install Flink 1.20.x, start JobManager on s1, TaskManagers on s1/s2/s3. Install `pip install apache-flink==1.20.*`. Verify with `flink list`.
6. **Connectors**: drop `spark-doris-connector` and `flink-doris-connector` jars into each engine's `jars/` lib dir.
7. **Python deps**: `pip install -r requirements.txt` on all nodes (confluent-kafka, mysql-connector-python, requests, pandas, pyarrow).
8. **Monitoring**: Prometheus + node-exporter on each node, Grafana on s1.
9. **Replay producer**: `python producer/producer.py`, reads slice from Doris via `mysql-connector-python`, publishes to Kafka. Run on s1.
10. **Run each angle**: scripts under `experiments/angle{1..4}/run.sh`. Each writes results to `results/<angle>/`.
11. **Aggregate**: `experiments/aggregate.py` reads CSVs from `results/` and regenerates `REPORT.md` + figures.
12. **Bundle**: `tar czf thesis_results.tar.gz results/ figures/ REPORT.md` for hand-in.

# Files to bring to cluster

- `thesis/engines/*.py`                    — Python detector logic (shared across engines)
- `streaming_anomaly.py` + `thesis/common.py` — Python reference detector + helpers
- `sql/ddl.sql`                            — Doris 4.1 table definitions (Aggregate + Unique key)
- `cluster/kafka.yml`                      — docker-compose for Kafka KRaft 3-broker
- `cluster/doris.yml`                      — docker-compose for Doris 4.1 (only if not using existing cluster)
- `cluster/monitoring.yml`                 — Prometheus + node-exporter + Grafana
- `jobs/pyspark/`                          — PySpark Structured Streaming job (`detector.py`)
- `jobs/pyflink/`                          — PyFlink DataStream job (`detector.py`)
- `producer/producer.py`                   — Python Doris → Kafka replay producer
- `python_baseline/consumer.py`            — confluent-kafka consumer + Doris Stream Load
- `requirements.txt`                       — Python deps for all jobs
- `experiments/angle{1..4}/run.sh`         — orchestration scripts
- `experiments/aggregate.py`               — post-run aggregation + plotting
- this file (`4_angles.md`)                — design doc

# Resolved decisions

1. **Doris version**: 4.1.0 (FE + 3 BE, MySQL protocol on 9030, HTTP Stream Load on 8030).
2. **Producer source**: replay from Doris (`mysql-connector-python` `SELECT ... ORDER BY datetime` on slice). Deterministic, reproducible. No parquet at runtime.
3. **Engine language**: Python throughout — PySpark + PyFlink. Keeps all three engines in the same language, simplifies code sharing (detector logic reused directly), and removes JVM build tooling from the thesis scope.

# Still open

4. Network bandwidth on cluster (1 Gbps vs 10 Gbps) — affects A4 saturation ceiling. Confirm via `iperf3 s1↔s2`.
5. Result hand-in format: raw CSVs + Markdown report, plus interactive Grafana dashboards?
6. Reuse existing remote Doris at `103.75.183.3:9030` (already populated for DATN) or stand up local Doris 4.1.0 on s1/s2/s3?
