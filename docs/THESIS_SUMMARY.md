# Thesis Summary — Streaming GPS Anomaly Detection over UFMS Bus Telemetry

## What it is

Bachelor's thesis benchmarking three streaming engines — **PySpark Structured Streaming**, **PyFlink DataStream**, **Python+confluent-kafka** — on real-world bus GPS data from Ho Chi Minh City's UFMS fleet. Core question: which engine best serves a live anomaly-detection + top-K busy route pipeline at production scale?

---

## Dataset

- **Source**: Doris table `stackie.gps_raw` — ~1B rows, 3077 vehicles, Jan–Jun 2025
- **Schema key quirk**: `x` = longitude, `y` = latitude (reversed from GIS standard); `datetime` = epoch **seconds** (not ms)
- **Stream backbone**: Kafka topic `ufms.telemetry`, 12 partitions, replication 3, zstd
- **Replay producer**: Python reads Doris slice → publishes JSON to Kafka at controlled rate

| Slice | Filter | Rows |
|---|---|---|
| small | 5 vehicles, 1 day (`2025-06-20`) | ~86 K |
| medium | 50 vehicles, 7 days (`2025-06-16..22`) | ~1.78 M |
| large | full month (`2025-06-01..30`) | ~30 M+ |

---

## Infrastructure (3-node cluster: stackie1/2/3)

| Service | Details |
|---|---|
| Kafka 4.1.2 | 3-broker KRaft, port 9092, stackie1–3 |
| Doris 4.0.5 | FE on stackie1:9030 (MySQL) / 8030 (HTTP), BE on stackie2+3 |
| Spark 3.5.x | Master stackie1:7077, workers on all 3 nodes |
| Flink 1.20.1 | JobManager stackie1:8081, TaskManagers on all 3 nodes |
| RustFS (S3) | stackie1:9000, bucket `stackie` |

---

## 4 Benchmark Angles

### Angle 1 — Online vs Batch Detection Accuracy
Compare streaming detectors (PySpark, PyFlink) against a single-process Python **batch oracle** with full hindsight.  
- Sink: `ufms.anomalies_online_spark` / `_flink` vs ground truth `ufms.anomalies_gt`
- Metrics: precision/recall/F1 per anomaly kind, detection latency p95
- Hypothesis: geometric anomalies (speeding, teleport, idle) reach F1 ≥ 0.85; statistical ones (z-score, harsh accel) lose ≥ 30% vs batch

### Angle 2 — Watermark Strategy Under Late GPS Arrivals
Sweep watermark slack K ∈ {0, 5, 15, 30, 60, 120} s while injecting 5% late events (exponential delay, mean 30 s).  
- Late events tapped via Flink `OutputTag` → `ufms.late_events`; PySpark via windowed aggregation workaround
- Metrics: recall-vs-oracle, end-to-end latency, dropped event count
- Goal: identify knee point (expect K=15 s for 5% lateness)

### Angle 3 — Streaming Feature Store with State Reuse
Prove shared feature computation (one job, N consumers) beats duplicated computation (N independent jobs).  
- Consumers: anomaly detector, ETA predictor, driver scorer
- PySpark: `foreachBatch` → 3 Doris sinks; PyFlink: 3 side outputs via `OutputTag`
- Metrics: cluster CPU seconds, per-consumer p95 latency, state size MB
- Hypothesis: shared topology ≥ 1.8× CPU reduction at 3 consumers

### Angle 4 — Engine Cost / Throughput / Ergonomics
Head-to-head benchmark at producer rates 1K → 1M rec/s, parallelism 4/8/12.  
- Find saturation throughput per engine
- Report $/M events (cloud-equivalent), LOC comparison, API ergonomics
- Hypothesis: Python baseline matches engines at ≤100K events; Flink overtakes Spark at ≥10M events

**Defense narrative chain**: Angle 4 picks engine → Angle 3 optimizes topology → Angle 1 verifies accuracy → Angle 2 tunes watermark for real-world late data.

---

## Idea 6 — Streaming Top-K Busy Routes/Cells (Extension)

Approximate **top-K h3 cells** (h3 resolution 8, ~460 m hexagons, ~5000 cells over HCM) per 5-min sliding window using streaming heavy-hitter sketches instead of exact `GROUP BY`.

**Algorithms benchmarked**:
- Exact baseline (oracle, `GROUP BY`)
- Space-Saving (Metwally 2005) — expected winner
- Misra-Gries (1982) — deterministic worst-case bound
- Count-Min Sketch + heap (Cormode 2005) — probabilistic, tunable
- Lossy Counting (Manku-Motwani 2002) — explicit error bound

**Key metric**: Precision@K, Average Relative Error (ARE), Kendall τ rank correlation vs oracle  
**Sink**: `ufms.topk_cells` (UNIQUE KEY on `window_end, engine, algo, run_id, rank`)

---

## Sink Tables (Doris `ufms` DB)

| Table | Angle | Model |
|---|---|---|
| `anomalies` | A1, A3 | Aggregate |
| `features` | A3 | Unique |
| `anomalies_online_spark` / `_flink` | A1 | Aggregate |
| `anomalies_gt` | A1 (oracle) | Aggregate |
| `anomalies_oracle` | A2 | Aggregate |
| `late_events` | A2 | Aggregate |
| `eta_pred`, `driver_score` | A3 | Unique |
| `bench_results` | A4 + Idea6 | Unique |
| `topk_cells` | Idea6 | Unique |

---

## Key Code Files

| File | Role |
|---|---|
| `utils.py` | `get_spark()` / `get_sedona()` helpers, S3A + Doris catalog pre-configured |
| `producer/producer.py` | Doris → Kafka replay at controlled `--rate-rps` with optional lateness injection |
| `jobs/pyspark/detector.py` | PySpark Structured Streaming anomaly detector |
| `jobs/pyflink/detector.py` | PyFlink DataStream anomaly detector |
| `python_baseline/consumer.py` | confluent-kafka consumer + Doris Stream Load |
| `sketches/` | Pure Python: Space-Saving, Misra-Gries, Count-Min, Lossy Counting |
| `common.py` | Shared detector logic (reused across all engines) |
| `to_use.py` | Decode base64 UFMS protobuf shards → Parquet |
| `upload_to_s3.py` | Distribute Parquet to RustFS bucket |
| `4_angles.md` | **Authoritative design doc** |
| `idea6_topk_routes.md` | Top-K angle spec, pitfalls, build order |

---

## Critical Pitfalls

- `x` = lon, `y` = lat — reversed; h3.geo_to_h3 takes (lat, lon) = (y, x)
- `datetime` = epoch **seconds** — do NOT multiply by 1000
- Watermark slack must be ≥ slide interval or late events miss their window
- Spark `foreachBatch` is at-least-once; rely on Doris `UNIQUE KEY` for idempotency
- Flink `with_idleness` required on idle Kafka partitions to advance watermark
- Doris Stream Load 503 under high commit rate — batch ≥ 5000 rows or use Routine Load
- 73% of HCM GPS points in a 0.6°×0.4° box → extreme skew for sketch benchmarks

---

## Results Structure

```
results/
  a1/<engine>/per_kind_metrics.csv
  a2/<engine>_slack_<K>.csv
  a3/topology_a.csv, topology_b.csv
  a4/<engine>_<rate>.csv
  idea6/<engine>_<algo>_<rate>_<run_id>.csv
figures/
  a1_pr_latency_<engine>.png
  a2_recall_vs_latency.png
  a3_cpu_vs_consumers.png
  a4_pareto.png
  i6_accuracy_vs_memory.png
  i6_throughput_pareto.png
```
