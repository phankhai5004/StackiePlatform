# Idea 6 — Streaming Top-K Busy Routes / Cells

Instructions for future Claude sessions working on the **Top-K busy routes** thesis angle. Self-contained — no need to re-derive context from `4_angles.md`.

---

## 1. Goal (1 paragraph)

Compute **top-K busiest h3 cells (or bus routes)** per sliding time window over the live UFMS bus GPS stream, using **approximate streaming heavy-hitter sketches** (Space-Saving, Misra-Gries, Count-Min) instead of exact `GROUP BY ... ORDER BY count DESC LIMIT K`. Compare three engines (PySpark Structured Streaming, PyFlink DataStream, Python+confluent-kafka baseline) on **accuracy vs latency vs memory** at scale 9.2M events/day per node. Output: defended choice of (algorithm, engine, parameters) for a production dispatcher dashboard.

## 2. Why useful (operator perspective)

HCM bus dispatcher needs answer "**which 10 routes / cells are overloaded right now**" every second to push extra buses or reroute around congestion. Exact top-K over 1B-row Doris table by `GROUP BY` is batch-only, latency >10s. Streaming sketch = top-K in <100ms RAM-only, error <1%, scales to 3 nodes × 12 partitions. Same primitive useful for:

- Top-K vehicles by harsh-brake count (driver risk dashboard)
- Top-K stations by passenger boarding rate (door_up events)
- Top-K hours-of-day by congestion (offline analysis cross-check)

## 3. Dataset facts you must remember

Verified 2026-05-16 against `stackie.gps_raw` on Doris:

- 1.002B rows total, 3077 vehicles, 5192 drivers, dates 2025-01-02..2025-06-25
- Typical day = ~9.2M rows, ~2350 vehicles
- `datetime` column = **epoch SECONDS** (not ms) — for local hour: `HOUR(FROM_UNIXTIME(datetime + 7*3600))`
- `x` = longitude, `y` = latitude (reversed from GIS standard)
- Bbox: 104.0–109.4 lon × 8.8–22.4 lat (Vietnam-wide; 73% HCM core 106.4–107/10.6–11)
- Speed capped at 121 km/h by sensor
- `sos` column always 0 — dead
- Skip Jan/Feb (too few vehicles); use Mar–Jun for benchmark load

## 4. Concrete problem statement

**Input stream**: Kafka topic `ufms.telemetry`, 12 partitions, replication 3, zstd. Each message = one UFMS BusWayPoint as JSON:

```json
{"vehicle":"51B22177","driver":"D123","event_t":1750359249,
 "emit_t":1750359250.123,"x":106.701,"y":10.776,"speed":35.4,
 "heading":182,"ignition":true,"aircon":true,
 "door_up":false,"door_down":false}
```

Producer reads `gps_raw` slice from Doris ordered by `datetime`, publishes at controlled rate.

**Key derivation** per event:
- `h3_cell` = h3.geo_to_h3(y, x, resolution=8) → ~460 m hexagons, ~5000 cells over HCM
- `route_id` = map-match to `hcm_bus_routes.gpkg` (4.2 MB GPKG in repo, ~150 routes) — fast approximate via nearest-route geohash lookup, NOT HMM (HMM is Tier-3 #8, separate angle)

**Aggregation**: sliding window `window=5min, slide=10s`, count distinct events per `h3_cell` (or `route_id`).

**Output**: every 10 s emit `(window_end, rank, cell_id, approx_count)` for `rank ∈ [1..K]`, K=10. Sink → Doris table `ufms.topk_cells`.

## 5. Algorithms under test

### 5.1 Exact baseline (oracle)
- `groupByKey(h3_cell).count()` over the window, then sort + take K
- Memory = O(N_unique_cells_in_window). For 5-min window: ~5000 cells × 8 bytes = 40 KB — small for HCM, but **doesn't scale** to per-(vehicle,cell) or longer windows
- This is the **ground truth** for accuracy measurement

### 5.2 Misra-Gries (deterministic)
- Maintain `k' = K/ε` counters (ε=0.01 → 1000 counters for K=10)
- On new key: if in map → ++count; else if free slot → insert; else decrement all
- Guarantee: any item with true freq > N/k' is in output. False positives possible, no false negatives for very-heavy hitters
- Memory: O(K/ε) — independent of stream cardinality
- **Use for**: deterministic worst-case bound

### 5.3 Space-Saving (deterministic)
- Stream-summary structure, k' counters, replaces minimum counter on miss
- Better empirical error than Misra-Gries with same k'
- Memory: O(K/ε)
- **Use for**: SOTA deterministic heavy hitters; expected winner

### 5.4 Count-Min Sketch + heap
- `w × d` integer matrix (w = ⌈e/ε⌉, d = ⌈ln(1/δ)⌉, e.g. ε=0.001, δ=0.01 → w=2719, d=5, ~54 KB)
- Plus min-heap of size K with point-query estimates
- Probabilistic — overestimates only
- **Use for**: standard sketch baseline; tunable error/memory

### 5.5 Lossy Counting (Manku-Motwani)
- Window into buckets of width 1/ε, periodic decrement, ε-deficient
- **Use for**: another deterministic option with explicit error bound

### 5.6 (Optional) Sliding-window variant
- Standard heavy hitters are over the whole stream. For windowed top-K use **ECM-sketch** or **WCSS (windowed count-min)** or just keep one sketch per `slide` bucket and merge K of them. Document tradeoff.

## 6. Engine implementation

### 6.1 PySpark Structured Streaming
```python
from pyspark.sql import functions as F
stream = (spark.readStream.format("kafka")
          .option("kafka.bootstrap.servers", "stackie1:9092,stackie2:9092,stackie3:9092")
          .option("subscribe", "ufms.telemetry")
          .option("startingOffsets", "earliest").load())
parsed = stream.select(F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*")
keyed  = parsed.withColumn("event_ts", F.col("event_t").cast("timestamp")) \
               .withColumn("h3_cell", h3_udf("y","x"))
windowed = (keyed.withWatermark("event_ts","30 seconds")
                  .groupBy(F.window("event_ts","5 minutes","10 seconds"),"h3_cell")
                  .count())
# For sketches: applyInPandasWithState (Spark ≥3.4) keyed by window, store SS struct
```
- Sketches via `applyInPandasWithState` — keep per-window Space-Saving in state, emit top-K each microbatch
- Sink: `foreachBatch` → Doris Stream Load (HTTP 8030)
- Run: `spark-submit --master spark://stackie1:7077 --conf spark.sql.shuffle.partitions=12 jobs/topk_spark.py`

### 6.2 PyFlink DataStream
```python
env = StreamExecutionEnvironment.get_execution_environment()
env.set_parallelism(12)
src = KafkaSource.builder() \
    .set_bootstrap_servers("stackie1:9092,stackie2:9092,stackie3:9092") \
    .set_topics("ufms.telemetry").set_group_id("topk-flink") \
    .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
    .set_value_only_deserializer(SimpleStringSchema()).build()
stream = env.from_source(src, WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)), "kafka")
# key_by h3_cell → window → ProcessWindowFunction storing SpaceSaving
keyed = stream.map(parse).key_by(lambda e: e.h3_cell) \
              .window(SlidingEventTimeWindows.of(Time.minutes(5), Time.seconds(10))) \
              .reduce(...).sink_to(DorisSink)
```
- True streaming (no microbatch). Use `KeyedProcessFunction` for sketches with `ValueState[SpaceSaving]`
- RocksDB state backend for memory pressure: `env.set_state_backend(EmbeddedRocksDBStateBackend())`
- Run: `flink run --python jobs/topk_flink.py --parallelism 12`

### 6.3 Python + confluent-kafka baseline
```python
from confluent_kafka import Consumer
import heapq
c = Consumer({"bootstrap.servers":"stackie1:9092,stackie2:9092,stackie3:9092",
              "group.id":"topk-py","auto.offset.reset":"earliest"})
c.subscribe(["ufms.telemetry"])
ss = SpaceSaving(k=1000)  # pure Python or numpy implementation
while True:
    msg = c.poll(0.1)
    if msg: ss.update(parse(msg).h3_cell)
    if time.time() - last_emit > 10:
        topk = ss.topk(10)
        stream_load_to_doris(topk)
```
- Single process on stackie1. No state distribution. Ceiling defines crossover point in benchmark.

## 7. Cluster usage map

| Node | Role |
|---|---|
| stackie1 | Kafka broker 1, Spark master (7077, UI 8090), Flink JobManager + TaskManager, Doris FE, **replay producer**, **Python baseline consumer**, Prometheus+Grafana |
| stackie2 | Kafka broker 2, Spark worker, Flink TaskManager, Doris BE |
| stackie3 | Kafka broker 3, Spark worker, Flink TaskManager, Doris BE |

- Kafka bootstrap: `stackie1:9092,stackie2:9092,stackie3:9092`
- Doris MySQL: `stackie1:9030` (creds `root` / `Stackie@DATN253`)
- Doris HTTP Stream Load: `stackie{1,2,3}:8030`
- Spark submit endpoint: `spark://stackie1:7077`
- Flink dashboard: `stackie1:8081`

Set Spark / Flink parallelism = 12 (matches Kafka partitions). Co-locate one TaskManager per Kafka broker for partition-local reads.

## 8. Doris sink schema

```sql
CREATE TABLE ufms.topk_cells (
    window_end DATETIME NOT NULL,
    engine     VARCHAR(16) NOT NULL,         -- 'spark' | 'flink' | 'python'
    algo       VARCHAR(16) NOT NULL,         -- 'exact' | 'ss' | 'mg' | 'cms' | 'lc'
    run_id     VARCHAR(32) NOT NULL,
    rank       INT NOT NULL,
    cell_id    VARCHAR(20) NOT NULL,         -- h3 cell or route_id
    approx_cnt BIGINT NOT NULL,
    emit_t     DATETIME NOT NULL,            -- engine wall-clock when emitted
    sink_t     DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (window_end, engine, algo, run_id, rank)
  DISTRIBUTED BY HASH(run_id) BUCKETS 12
  PROPERTIES ("replication_num"="2");
```

Same `bench_results` UNIQUE table (already exists) for per-run aggregate metrics.

## 9. Benchmark methodology

### 9.1 Variables to sweep

| Variable | Values |
|---|---|
| Engine | PySpark \| PyFlink \| Python-baseline |
| Algorithm | exact \| Space-Saving \| Misra-Gries \| CMS+heap \| Lossy-Counting |
| ε (error bound) | 0.001, 0.01, 0.05 |
| K | 5, 10, 50 |
| Window | 1min/1s, 5min/10s, 30min/1min (size/slide) |
| Producer rate | 1 K, 10 K, 100 K, 1 M rec/s |
| Parallelism | 4, 8, 12 |
| Slice | small (1d), medium (7d), large (30d) |

Don't sweep all combinations — use OFAT (one factor at a time) around a baseline (`Flink, SS, ε=0.01, K=10, 5min/10s, 100K rps, par=12, medium`).

### 9.2 Metrics

**Accuracy** (vs exact oracle from Doris `GROUP BY`):
- **Precision@K** = |reported_topk ∩ true_topk| / K
- **Recall@K** = same numerator / K (when |true_topk|=K, P=R)
- **Average Relative Error (ARE)** = mean over reported items of |est − true| / true
- **Rank correlation** (Kendall τ or Spearman ρ) between predicted and true rank
- **Tail miss rate** at the K/2K boundary (does the sketch confuse rank 9 vs rank 11?)

**Latency**:
- Event-time → emit-time p50/p95/p99: `emit_t - max(event_t in window)`
- Wall-clock end-to-end p50/p95/p99: `sink_t - max(emit_t)`
- Window-close latency: time from window watermark close → row appears in Doris

**Throughput**:
- Sustained rec/s at zero consumer lag (Kafka `kafka-consumer-groups --describe`)
- Saturation rec/s (lag grows unbounded)

**Resource**:
- Memory: JVM heap (Spark executor / Flink TaskManager) + sketch state size, sampled every 5 s via JMX exporter
- CPU% per node via node_exporter
- Network MB/s per node (1 Gbps LAN ceiling = 125 MB/s)

**Correctness invariants** (must hold or run is invalid):
- Total counts across top-K + tail = total events in window (no double count, no drop)
- Each window emitted exactly once (idempotency via `UNIQUE KEY`)
- Watermark monotonic (Flink UI / Spark progress logs)

### 9.3 Procedure per run

1. **Pre-warm**: create Doris tables, flush BE tablets, clear `ufms.topk_cells` for this `run_id`
2. **Compute oracle** offline:
   ```sql
   SELECT window_end, h3_cell, COUNT(*) c
   FROM gps_raw
   WHERE event_date BETWEEN ... AND ...
   GROUP BY window(datetime,'5min','10s'), h3_cell
   ```
   Write to `ufms.topk_oracle`. Slow (~10 min for medium slice) — do once per slice.
3. **Start engine**: `spark-submit` / `flink run` / `python topk_baseline.py`. Wait 60 s warmup.
4. **Start producer**: `python producer/producer.py --rate-rps {R} --slice medium`
5. **Run 5 min steady state**. Capture metrics every 5 s via Prometheus.
6. **Drain**: stop producer, wait until consumer lag = 0, snapshot final state size.
7. **Stop engine**. Capture Spark/Flink Web UI screenshots (DAG, watermark, state size).
8. **Compute accuracy**: SQL join `topk_cells` vs `topk_oracle` per `(window_end, engine, algo, run_id)`, write metrics to `bench_results`.
9. **Repeat 5 runs**. Report mean ± stdev.

### 9.4 Reporting

CSV per run: `results/idea6/<engine>_<algo>_<rate>_<run_id>.csv`. Aggregate plots:

- `figures/i6_accuracy_vs_memory.png` — ε sweep
- `figures/i6_throughput_pareto.png` — rec/s × p95-latency
- `figures/i6_engine_compare.png` — bar chart accuracy + latency + memory at baseline config
- `figures/i6_saturation.png` — rate vs lag curve, mark saturation point per engine

## 10. What makes a "good" streaming algorithm

Ranked importance for THIS workload (top-K busy cells):

1. **Bounded memory** independent of cardinality — must hold worst-case 5000-cell × 100 windows in state
2. **Sub-linear update** — O(1) amortized per event (all four sketches qualify)
3. **Error bound provable** in terms of (K, ε) — Space-Saving and Misra-Gries both give `f̂ ≤ f ≤ f̂ + εN` deterministically
4. **Mergeable** — can combine sketches from N parallel tasks losslessly (Space-Saving merge proven; CMS merge by matrix add)
5. **Recoverable from checkpoint** — serializable state; Flink/Spark both support this for the four sketches
6. **Empirically tight** — observed error << theoretical bound (SS typically beats MG by 2–5× in practice)
7. **Robust to skew** — performance doesn't collapse when 1 cell holds 50% of mass (real risk: HCM bus terminal District 1)
8. **Implementable in pure Python** — needed for baseline engine; Java/Scala only sketches lose comparability

A bad algorithm fails 1, 4, or 7. Exact `GROUP BY` fails 1.

## 11. What makes a "good" streaming TOOL (engine)

Use these criteria to defend engine choice. Don't pick one based on marketing.

| Criterion | How to measure on YOUR cluster |
|---|---|
| **Throughput at p95-latency < 2 s SLA** | Producer rate at which lag stays bounded |
| **Memory per 1M events** | Heap dump diff before/after 1M events, divided |
| **State backend options** | Flink has HashMap+RocksDB; Spark has internal state store only |
| **Event-time semantics** | Both have watermark, but Flink has per-operator watermarks vs Spark stream-wide |
| **Exactly-once sink** | Flink + Doris connector EXACTLY_ONCE; Spark + Doris is AT_LEAST_ONCE — affects correctness |
| **Recovery time after task failure** | Kill one TaskManager / executor, measure time to resume zero-lag |
| **Backpressure handling** | Inject 2× producer burst, observe lag spike and recovery shape |
| **Python ergonomics** | LOC for equivalent topology; ease of UDF / state APIs |
| **Operational ops** | CLI for job submission, dashboard, log aggregation, upgrade-in-place |
| **Cost** | Sustained throughput / CPU-core-hour — engine that needs 12 cores to match another at 8 is 1.5× more expensive |

**Tooling-specific gotchas**:
- **Spark micro-batch latency floor** ≈ 100 ms even when trigger=Continuous; do not promise sub-100ms
- **Flink Python worker overhead** ≈ 30% throughput penalty vs Java; same penalty applies to PySpark UDF — both Python engines start from this handicap
- **Spark stateful Python (`applyInPandasWithState`)** requires Spark ≥ 3.4; confirm your cluster (Spark 3.5.x per `utils.py`)
- **Flink RocksDB** spills state to disk → faster recovery but ~20% slower steady state; report both
- **Doris Stream Load contention**: never per-row insert; use batch interval matching engine micro-batch (Spark 10s, Flink 1s commit)

## 12. Producer (must build first)

```python
# producer/producer.py
import mysql.connector, json, time
from confluent_kafka import Producer
DB = mysql.connector.connect(host="stackie1",port=9030,user="root",
                             password="Stackie@DATN253",database="stackie")
P = Producer({"bootstrap.servers":"stackie1:9092,stackie2:9092,stackie3:9092",
              "compression.type":"zstd","linger.ms":20,"batch.size":131072})
cur = DB.cursor(dictionary=True, buffered=False)
cur.execute("SELECT vehicle,datetime,driver,speed,x,y,heading,ignition,aircon,"
            "door_up,door_down FROM gps_raw "
            "WHERE event_date BETWEEN %s AND %s "
            "ORDER BY datetime", (start,end))
target_rps = args.rate_rps
t0 = time.time(); n = 0
for row in cur:
    row["emit_t"] = time.time()
    P.produce("ufms.telemetry", json.dumps(row), key=row["vehicle"])
    n += 1
    if n % 1000 == 0:
        target_n = (time.time()-t0) * target_rps
        if n > target_n: time.sleep((n-target_n)/target_rps)
P.flush()
```

Key by `vehicle` so all events of one vehicle land in one partition (locality for sketch state).

## 13. Step-by-step build order

1. **Producer** (`producer/producer.py`) — without this nothing works
2. **Oracle generator** — SQL writing `ufms.topk_oracle` for chosen slice
3. **Pure Python sketches** (`sketches/{space_saving,misra_gries,count_min,lossy_counting}.py`) — share across all engines
4. **Python baseline consumer** (`python_baseline/topk.py`)
5. **PySpark job** (`jobs/spark/topk.py`) — use `applyInPandasWithState` with sketches
6. **PyFlink job** (`jobs/flink/topk.py`) — `KeyedProcessFunction` with `ValueState[bytes]` holding pickled sketch
7. **Bench harness** (`bench/run.sh`) — orchestrates start/stop, captures metrics
8. **Accuracy join** (`bench/accuracy.sql`) — compute P@K, R@K, ARE, τ
9. **Aggregator** (`bench/aggregate.py`) — emit CSVs + figures

## 14. Pitfalls to avoid (will burn time if ignored)

- **`datetime` is epoch seconds not ms** — multiplying by 1000 anywhere = silent off-by-1000 in window math
- **`x = lon, y = lat`** — h3.geo_to_h3 takes (lat, lon) = (y, x); reversing = points land in wrong continent
- **Speed cap 121 km/h** is a sensor artifact, not a real ceiling; if you do harsh-accel features later, document
- **Skew in HCM core** — 73% of points in 0.6°×0.4° box; some h3 cells will hold 100k events/window; sketch with K/ε counters where K/ε < cardinality_of_hot_keys will degenerate to "always those K". Test ε sweep here.
- **Watermark slack interacts with sliding window** — if slack < slide, late events miss their window; pick slack ≥ slide
- **Doris Stream Load 503** under high commit rate — batch size ≥ 5000 rows or use Routine Load
- **Flink Python checkpoint size** can balloon when state holds Python objects; serialize sketches to bytes with `pickle.dumps`
- **Spark `foreachBatch` is at-least-once** — sink rows can duplicate on retry; rely on Doris `UNIQUE KEY` for idempotency
- **Don't benchmark on a single day if slice cardinality is unstable**; use medium slice (7 days)
- **Compare engines under identical Kafka group offsets**, otherwise one engine reads a faster slice
- **Python GC pause** in baseline can dominate p99 — disable cyclic GC during steady state or report with/without

## 15. Stretch goals (only if time left)

- **Mergeable sketch over geographically partitioned producers** — simulate two cities, merge sketches in a final operator, prove no loss vs single-source
- **Adversarial workload** — synthetic skew where one key gets 99% of mass; compare sketches' worst-case
- **Approximate distinct** combined with top-K (HLL per cell stored alongside SS counter) → "top 10 cells AND how many unique vehicles in each"
- **Online ε tuning** — auto-shrink ε when memory budget tight (CMS rebuild on watermark close)

## 16. Out of scope (do NOT do)

- Map-matching via HMM Viterbi — that's a separate angle (Tier-3 #8 in `4_angles.md` discussion)
- Comparing to Storm / Heron / Beam — keep engines = {Spark, Flink, Python baseline}
- Different language baselines (Java, Go) — keep Python only
- Real-time visualization beyond Grafana dashboard
- Cost analysis in AWS dollars — note as future work

## 17. Deliverables for thesis chapter

1. **Problem framing** — top-K heavy hitter on geo-stream, operator value, formal definition
2. **Algorithm survey** — table of 5 sketches with bounds (memory, error, mergeable, deterministic)
3. **System design** — Kafka → engine → sketch → Doris pipeline with diagram
4. **Engine comparison** — Pareto plot + criteria table from §11
5. **Accuracy results** — P@K, ARE, τ vs ε for each sketch, with confidence intervals
6. **Throughput/latency results** — saturation curve per engine, p95 latency at production rate (300 ev/s and 100K ev/s)
7. **Failure mode case study** — kill a TaskManager mid-run, plot lag recovery
8. **Recommendation** — chosen (engine, algo, ε, K) for HCM bus dispatcher
9. **Reproducibility** — `bench/run.sh`, seed, slice IDs, commit hash

## 18. Anti-goals — things that LOOK like good thesis material but aren't

- Implementing your own novel sketch — research has settled this; just benchmark and combine
- Building a UI / mobile app on top — distraction from algorithmic core
- Comparing >3 engines — diminishing returns past 3
- Tuning JVM GC for hours — report defaults + 1 tuned variant max
- Spending weeks on map-matching accuracy — h3 cell is enough granularity for top-K

## 19. Memory updates other Claude sessions should care about

- `datetime` is **epoch SECONDS** (not ms). Memory file `project_thesis_schema.md` was wrong, fixed 2026-05-16.
- Flink 1.20.1 installed `/opt/flink` on all 3 nodes with `flink-connector-kafka-3.3.0-1.20.jar` and `flink-doris-connector-1.20-26.1.1.jar` already in `/opt/flink/lib`.
- `sos` column always 0 — useless feature.
- Driver-shift signal real (up to 8 drivers/vehicle/day) but irrelevant here — that's a separate angle.

## 20. References to read before coding

- Metwally, Agrawal, El Abbadi 2005 — *Efficient Computation of Frequent and Top-k Elements in Data Streams* (Space-Saving paper)
- Cormode, Muthukrishnan 2005 — *An Improved Data Stream Summary: the Count-Min Sketch*
- Misra, Gries 1982 — *Finding repeated elements*
- Manku, Motwani 2002 — *Approximate Frequency Counts over Data Streams* (Lossy Counting)
- Flink docs: `KeyedProcessFunction`, `WatermarkStrategy.for_bounded_out_of_orderness`
- Spark docs: `applyInPandasWithState` (Structured Streaming Programming Guide)
- Doris docs: Stream Load, Routine Load, Flink Connector, Spark Connector
