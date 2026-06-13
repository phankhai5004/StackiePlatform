# Graph Report - .  (2026-06-13)

## Corpus Check
- Large corpus: 501 files · ~276,734 words. Semantic extraction will be expensive (many Claude tokens). Consider running on a subfolder.

## Summary
- 737 nodes · 1124 edges · 84 communities (66 shown, 18 thin omitted)
- Extraction: 98% EXTRACTED · 2% INFERRED · 0% AMBIGUOUS · INFERRED: 27 edges (avg confidence: 0.81)
- Token cost: 0 input · 0 output

## Community Hubs (Navigation)
- [[_COMMUNITY_Thesis & Infra Concepts|Thesis & Infra Concepts]]
- [[_COMMUNITY_Flink Java Types|Flink Java Types]]
- [[_COMMUNITY_Benchmark Harness (run.sh)|Benchmark Harness (run.sh)]]
- [[_COMMUNITY_Flink TopK Job (Java)|Flink TopK Job (Java)]]
- [[_COMMUNITY_Doris Sink Benchmark|Doris Sink Benchmark]]
- [[_COMMUNITY_Domain & Data Model|Domain & Data Model]]
- [[_COMMUNITY_Kafka Benchmark|Kafka Benchmark]]
- [[_COMMUNITY_Smoke Test|Smoke Test]]
- [[_COMMUNITY_Sketches Demo (archive)|Sketches Demo (archive)]]
- [[_COMMUNITY_Bench Visualization|Bench Visualization]]
- [[_COMMUNITY_Count-Min Sketch|Count-Min Sketch]]
- [[_COMMUNITY_Misra-Gries Sketch|Misra-Gries Sketch]]
- [[_COMMUNITY_Streaming Simulation (archive)|Streaming Simulation (archive)]]
- [[_COMMUNITY_Lossy Counting Sketch|Lossy Counting Sketch]]
- [[_COMMUNITY_Benchmark Angles & Algorithms|Benchmark Angles & Algorithms]]
- [[_COMMUNITY_Accuracy Aggregation|Accuracy Aggregation]]
- [[_COMMUNITY_Cost Analysis|Cost Analysis]]
- [[_COMMUNITY_Dask TopK Engine|Dask TopK Engine]]
- [[_COMMUNITY_PyFlink TopK Engine|PyFlink TopK Engine]]
- [[_COMMUNITY_Space-Saving Sketch|Space-Saving Sketch]]
- [[_COMMUNITY_Community 20|Community 20]]
- [[_COMMUNITY_Community 21|Community 21]]
- [[_COMMUNITY_Community 22|Community 22]]
- [[_COMMUNITY_Community 23|Community 23]]
- [[_COMMUNITY_Community 24|Community 24]]
- [[_COMMUNITY_Community 25|Community 25]]
- [[_COMMUNITY_Community 26|Community 26]]
- [[_COMMUNITY_Community 27|Community 27]]
- [[_COMMUNITY_Community 28|Community 28]]
- [[_COMMUNITY_Community 29|Community 29]]
- [[_COMMUNITY_Community 30|Community 30]]
- [[_COMMUNITY_Community 31|Community 31]]
- [[_COMMUNITY_Community 32|Community 32]]
- [[_COMMUNITY_Community 33|Community 33]]
- [[_COMMUNITY_Community 34|Community 34]]
- [[_COMMUNITY_Community 35|Community 35]]
- [[_COMMUNITY_Community 36|Community 36]]
- [[_COMMUNITY_Community 37|Community 37]]
- [[_COMMUNITY_Community 38|Community 38]]
- [[_COMMUNITY_Community 39|Community 39]]
- [[_COMMUNITY_Community 40|Community 40]]
- [[_COMMUNITY_Community 41|Community 41]]
- [[_COMMUNITY_Community 42|Community 42]]
- [[_COMMUNITY_Community 43|Community 43]]
- [[_COMMUNITY_Community 44|Community 44]]
- [[_COMMUNITY_Community 45|Community 45]]
- [[_COMMUNITY_Community 46|Community 46]]
- [[_COMMUNITY_Community 47|Community 47]]
- [[_COMMUNITY_Community 48|Community 48]]
- [[_COMMUNITY_Community 49|Community 49]]
- [[_COMMUNITY_Community 50|Community 50]]
- [[_COMMUNITY_Community 51|Community 51]]
- [[_COMMUNITY_Community 52|Community 52]]
- [[_COMMUNITY_Community 53|Community 53]]
- [[_COMMUNITY_Community 54|Community 54]]
- [[_COMMUNITY_Community 55|Community 55]]
- [[_COMMUNITY_Community 56|Community 56]]
- [[_COMMUNITY_Community 57|Community 57]]
- [[_COMMUNITY_Community 59|Community 59]]
- [[_COMMUNITY_Community 60|Community 60]]
- [[_COMMUNITY_Community 61|Community 61]]
- [[_COMMUNITY_Community 62|Community 62]]
- [[_COMMUNITY_Community 64|Community 64]]
- [[_COMMUNITY_Community 65|Community 65]]
- [[_COMMUNITY_Community 66|Community 66]]
- [[_COMMUNITY_Community 68|Community 68]]
- [[_COMMUNITY_Community 69|Community 69]]
- [[_COMMUNITY_Community 70|Community 70]]
- [[_COMMUNITY_Community 71|Community 71]]
- [[_COMMUNITY_Community 72|Community 72]]

## God Nodes (most connected - your core abstractions)
1. `log()` - 24 edges
2. `run.sh script` - 18 edges
3. `String` - 16 edges
4. `SpaceSaving` - 15 edges
5. `run_sweep_n_reps()` - 14 edges
6. `Exact` - 14 edges
7. `LossyCounting` - 14 edges
8. `MisraGries` - 14 edges
9. `Idea 6 - Streaming Top-K Busy Routes/Cells` - 14 edges
10. `CountMinSketch` - 13 edges

## Surprising Connections (you probably didn't know these)
- `run_python()` --calls--> `make_sketch()`  [INFERRED]
  archive/benchmark_compare.py → src/stackie/sketches/__init__.py
- `simulate()` --calls--> `make_sketch()`  [INFERRED]
  archive/simulate_streaming.py → src/stackie/sketches/__init__.py
- `run()` --calls--> `make_sketch()`  [INFERRED]
  engines/python/topk.py → src/stackie/sketches/__init__.py
- `stream_events_pymysql()` --calls--> `geo_to_h3()`  [EXTRACTED]
  archive/benchmark_compare.py → src/stackie/common.py
- `run_python()` --calls--> `get_windows()`  [EXTRACTED]
  archive/benchmark_compare.py → src/stackie/common.py

## Import Cycles
- None detected.

## Hyperedges (group relationships)
- **Doris to Kafka to Engine to Doris Pipeline** — stackie_gps_raw, producer_py, ufms_telemetry_topic, bench_spark_py, ufms_sink_tables [EXTRACTED 1.00]
- **Streaming Engine Comparison Set** — pyspark_structured_streaming, pyflink_datastream, python_confluent_kafka_baseline [EXTRACTED 1.00]
- **Heavy-Hitter Sketch Algorithm Set** — space_saving, misra_gries, count_min_sketch, lossy_counting, exact_oracle_baseline [EXTRACTED 1.00]
- **Three-Engine Streaming Top-K Benchmark** — thesis_report_thesis_pyspark_structured_streaming, thesis_report_thesis_native_jvm_flink, thesis_report_thesis_python_baseline [EXTRACTED 1.00]
- **Four Heavy-Hitter Sketch Algorithms Compared** — thesis_report_thesis_space_saving, thesis_report_thesis_misra_gries, thesis_report_thesis_count_min_sketch, thesis_report_thesis_lossy_counting [EXTRACTED 1.00]
- **Top-K Accuracy Metric Suite** — thesis_report_thesis_precision_at_k, thesis_report_thesis_are, thesis_report_thesis_kendall_tau [EXTRACTED 1.00]

## Communities (84 total, 18 thin omitted)

### Community 0 - "Thesis & Infra Concepts"
Cohesion: 0.06
Nodes (46): Real-Time Top-K Busy-Route Detection Thesis, Apache Doris 4.0.5, Apache Kafka 4.1.2 (KRaft), Average Relative Error (ARE), Benchmark Harness (OFAT, 9-step protocol), Akidau et al. 2015 (Dataflow Model), Carbone et al. 2017 (Flink State Management), Chintapalli et al. 2016 (Yahoo Streaming Benchmark) (+38 more)

### Community 1 - "Flink Java Types"
Cohesion: 0.14
Nodes (13): Long, Map, String, Entry, List, Serializable, CountMin, Exact (+5 more)

### Community 2 - "Benchmark Harness (run.sh)"
Cohesion: 0.20
Nodes (31): die(), ensure_services(), flink_down(), FLINK_HOME, flink_is_up(), flink_up(), log(), PATH (+23 more)

### Community 3 - "Flink TopK Job (Java)"
Cohesion: 0.12
Nodes (16): Collector, Configuration, Context, DorisSink, Double, String, Long, Map (+8 more)

### Community 4 - "Doris Sink Benchmark"
Cohesion: 0.11
Nodes (24): generate_batch(), loader_worker(), main(), pct(), Layer 3 — Doris Stream Load sink benchmark.  Tests:   D1: batch size sweep — mea, One loader: pushes `batches` batches sequentially., Build CSV string of n rows., Stream Load one batch (handles FE→BE 307 redirect with re-attached auth). (+16 more)

### Community 5 - "Domain & Data Model"
Cohesion: 0.12
Nodes (22): Angle 2 - Watermark Strategy Under Late GPS, Angle 3 - Streaming Feature Store State Reuse, Checkpoint Dates (Ingestion Resume Markers), CLAUDE.md Project Guidance, 3-Node Cluster (stackie1/2/3), Repeatable Data Slices (small/medium/large), datetime as Epoch Seconds Convention, 4-Angle Defense Narrative Chain (+14 more)

### Community 6 - "Kafka Benchmark"
Cohesion: 0.16
Nodes (16): get_consumer_lag(), get_under_replicated(), LagMonitor, main(), Path, Part 1 — Kafka Cluster Benchmark.  Covers all metrics from benchmark_kafka_spark, Generator: reads pre-exported partition CSV files round-robin.      Round-robin, Generator: streams rows from Doris without loading all into memory.      max_row (+8 more)

### Community 7 - "Smoke Test"
Cohesion: 0.16
Nodes (19): cluster_health(), consume_smoke(), main(), produce_smoke(), Smoke test: verify Kafka cluster + Spark pipeline end-to-end.  Steps:   1. Produ, spark_smoke(), Path, Event (+11 more)

### Community 8 - "Sketches Demo (archive)"
Cohesion: 0.17
Nodes (5): count_min_topk(), CountMinSketch, Visualize Top-K heavy-hitter algorithms on a small synthetic stream. Algorithms:, Returns dict of {key: (estimated_count, max_error)}, space_saving()

### Community 9 - "Bench Visualization"
Cohesion: 0.35
Nodes (15): fig_batch_timeseries(), fig_kafka_perf_latency(), fig_kafka_perf_throughput(), fig_kafka_realistic(), fig_nosink_vs_e2e(), fig_spark_e2e_latency(), fig_spark_e2e_throughput(), fig_spark_nosink_throughput() (+7 more)

### Community 10 - "Count-Min Sketch"
Cohesion: 0.16
Nodes (5): CountMinSketch, _fnv_hash(), Count-Min Sketch + min-heap for top-K (Cormode & Muthukrishnan 2005)., Deterministic FNV-1a variant seeded for independent hash rows., w × d integer matrix with min-heap tracking top-K estimated items.      w = ceil

### Community 11 - "Misra-Gries Sketch"
Cohesion: 0.13
Nodes (4): MisraGries, Misra-Gries heavy-hitter sketch (Misra & Gries 1982)., Process one event (count=1)., Maintains at most `capacity` counters.      Guarantee: any item with true freque

### Community 12 - "Streaming Simulation (archive)"
Cohesion: 0.21
Nodes (13): compute_accuracy(), load_events(), main(), print_report(), Simulate streaming top-K pipeline using PySpark batch + Python for loop. No Kafk, Compare each algo against exact. exact always scores 1.0 (self-reference)., Read gps_raw via pymysql, compute h3_cell on driver. Returns list of (t, cell)., For each event: update sketch for all 30 overlapping windows.     Emit window wh (+5 more)

### Community 13 - "Lossy Counting Sketch"
Cohesion: 0.14
Nodes (3): LossyCounting, Lossy Counting algorithm (Manku & Motwani 2002)., Stream divided into buckets of width B = floor(1/ε).     Each entry: (key, count

### Community 14 - "Benchmark Angles & Algorithms"
Cohesion: 0.23
Nodes (13): Angle 1 - Online vs Batch Detection Accuracy, Angle 4 - Engine Cost/Throughput/Ergonomics, Idea 6 - Streaming Top-K Busy Routes/Cells, Exact GROUP BY Oracle Baseline, Lossy Counting (Manku-Motwani 2002), Manku & Motwani 2002 (Lossy Counting), Misra-Gries Sketch (1982), Misra & Gries 1982 (Finding Repeated Elements) (+5 more)

### Community 15 - "Accuracy Aggregation"
Cohesion: 0.26
Nodes (12): fetch(), main(), plot_accuracy_vs_memory(), plot_engine_compare(), plot_saturation(), plot_throughput_pareto(), Reads benchmark results from Doris bench_results + topk_cells and generates the, Figure 3: Bar chart — accuracy, latency, memory at baseline config. (+4 more)

### Community 16 - "Cost Analysis"
Cohesion: 0.19
Nodes (13): ufms.bench_results Table, compute_costs.py (Cost Calculator), Cormode & Muthukrishnan 2005 (Count-Min), Cost Analysis Report, Per-Run Cost Model Formula, Pricing Snapshot 2026-06-01, Count-Min Sketch + Heap (Cormode 2005), Cost Analysis Plan (+5 more)

### Community 17 - "Dask TopK Engine"
Cohesion: 0.22
Nodes (11): main(), merge_into(), process_rows(), Dask distributed micro-batch top-K (4th engine).  Distributed BATCH model: the m, Micro-batch loop: poll Kafka, distribute the batch's window updates across     D, Worker task: rows=[(t,x,y),...] -> ({(ws,we): sketch}, peak_state_bytes)., Driver-side: CSV -> list of (event_t, x, y)., Merge a partition's window→sketch map into the running global map. (+3 more)

### Community 18 - "PyFlink TopK Engine"
Cohesion: 0.21
Nodes (8): main(), PyFlink DataStream top-K with per-window SpaceSaving state.  Architecture (two-s, Keyed by window_end (long, epoch s).     State: one sketch per window_end value., run(), WindowSketchProcess, KeyedProcessFunction, Bulk-insert rows into Doris via HTTP Stream Load (JSON Lines).      Doris FE ret, stream_load()

### Community 20 - "Community 20"
Cohesion: 0.24
Nodes (12): bench_kafka.py (Layer 1 Driver), bench_spark.py (Spark Streaming + Doris Sink Driver), Kafka + Spark Cluster Benchmark Plan, Benchmark Steps (Kafka + Spark Thesis Run), Chrony LAN Time Sync (no external NTP), Thesis Figures Plan, Doris FE-to-BE 307 Stream Load Redirect, End-to-End Latency Decomposition (per-hop) (+4 more)

### Community 21 - "Community 21"
Cohesion: 0.18
Nodes (8): Load Kafka and Spark infra benchmark CSV results into ufms.infra_bench_results., parse_perf(), Path, Load K7 (partitions) + K8 (broker-kill) results into ufms.infra_bench_results., main(), Oracle generator: compute exact top-K per sliding window from gps_raw using Spar, run(), Shared utilities for idea6 top-K streaming pipeline.

### Community 22 - "Community 22"
Cohesion: 0.33
Nodes (11): agg(), fetch_df(), fig_algo_compare(), fig_capacity(), fig_engine_compare(), fig_eps_sweep(), fig_pareto(), main() (+3 more)

### Community 24 - "Community 24"
Cohesion: 0.29
Nodes (10): compute_accuracy(), get_top_vehicles(), main(), print_report(), Benchmark: Pure Python vs PySpark on top-300 vehicles by GPS count. Measures thr, Generator — yields (t, cell) in time order, one row at a time.     Fetches day-b, Compare each algo vs exact. Returns {algo: {p_at_k, are, windows}}., run_python() (+2 more)

### Community 25 - "Community 25"
Cohesion: 0.33
Nodes (10): cost_row(), main(), process_bench_results(), process_infra_bench_results(), query_doris(), Process bench_results (top-K accuracy runs).     cpu/rss not measured → vcpu_hr, Process infra_bench_results (Kafka/Spark/Doris infra layer).     duration_s from, Manually verify 3 key cells; stop if any off by ~10×. (+2 more)

### Community 26 - "Community 26"
Cohesion: 0.29
Nodes (8): doris_ok(), FLINK_HOME, JAVA_HOME, KAFKA_HOME, restart_flink(), say(), SPARK_HOME, flink_gapfill.sh script

### Community 27 - "Community 27"
Cohesion: 0.29
Nodes (8): main(), match_pids(), VmRSS in kB from /proc/<pid>/status., utime + stime (fields 14,15) from /proc/<pid>/stat., read_cmdline(), read_jiffies(), read_rss_kb(), Pattern

### Community 28 - "Community 28"
Cohesion: 0.31
Nodes (9): build_tab_cost_3(), fetch_data(), fig_cost_3(), fig_cost_3b_state(), main(), query(), Tab-cost-3: per-row accuracy + cost + measured sketch state, by engine/algo/eps., Bar: measured sketch state footprint (MB) per algo — Python baseline.      Headl (+1 more)

### Community 29 - "Community 29"
Cohesion: 0.33
Nodes (8): build_events_df(), build_spark(), main(), make_sketch_fn(), PySpark batch top-K simulation — no for-loop on driver.  Pipeline:   1. Read gps, Returns a function suitable for applyInPandas.     Input pandas DF: (window_end, Returns DataFrame(window_end LONG, h3_cell STRING)., run_algo()

### Community 30 - "Community 30"
Cohesion: 0.36
Nodes (8): compute_accuracy(), compute_latency(), get_commit_hash(), main(), query(), Compute accuracy + latency metrics for a completed bench run, then write one com, Aggregate P@K, recall@K, ARE in Doris SQL (single query, no Python loops).     K, p50/p95/p99 of true e2e latency (sink_wall − producer ingest_t) in ms.      Uses

### Community 31 - "Community 31"
Cohesion: 0.33
Nodes (8): build_oracle(), _h3_cell(), load_events(), main(), Path, Build ufms.topk_oracle from pre-exported CSV slice files.  Uses the same 50-vehi, Return sorted list of (event_t_seconds, h3_cell) from all part-*.csv files., Sliding-window two-pointer → topk_oracle rows. Returns total rows written.

### Community 32 - "Community 32"
Cohesion: 0.25
Nodes (9): Multi-Session Checkpoint Protocol, Thesis Master Plan, HCMUT Thesis LaTeX Template, Sketch Mergeability Property, Metwally et al. 2005 (Space-Saving), OFAT (One-Factor-At-A-Time) Sweep Strategy, Space-Saving Sketch (Metwally 2005), LPPL 1.3c License (HCMUT Template) (+1 more)

### Community 33 - "Community 33"
Cohesion: 0.22
Nodes (9): ClickHouse Engine (3-shard distributed), TPC-DS Scalability Benchmark Plan, Doris Query Engine, parity_audit.py, Spark + Iceberg Engine, Statistical Rigor (5 reps, 95% CI), tpcds_bench.results Table, TPC-DS Cancelled (Cluster Instability) (+1 more)

### Community 34 - "Community 34"
Cohesion: 0.43
Nodes (7): FLINK_HOME, log(), PATH, SPARK_HOME, wait_doris_stable(), wait_lag_zero(), bench_kafka.sh script

### Community 35 - "Community 35"
Cohesion: 0.39
Nodes (7): fetch_data(), fig_cost_1(), fig_cost_2(), main(), query(), Bar chart: $/1M events per engine × profile (mean ± std, n=10 reps)., Stacked bar: cost decomposition per engine (cpu_compute / mem_compute / egress).

### Community 36 - "Community 36"
Cohesion: 0.25
Nodes (4): Exact counter — ground truth for accuracy evaluation., make_sketch(), Factory: returns a fresh sketch for the given algorithm name., Space-Saving heavy-hitter sketch (Metwally, Agrawal, El Abbadi 2005).

### Community 37 - "Community 37"
Cohesion: 0.25
Nodes (7): start-jupyter.sh script, DORIS, HOME, JAVA_HOME, KAFKA_HOME, PATH, SPARK_HOME

### Community 38 - "Community 38"
Cohesion: 0.38
Nodes (5): k7(), parse_perf_test(), Path, K7 partition-count sweep + K8 broker-kill viz., Parse kafka-producer-perf-test.sh stdout. Last line is summary.

### Community 39 - "Community 39"
Cohesion: 0.33
Nodes (7): Chintapalli et al. 2016 (Yahoo Streaming Benchmark), Infrastructure Benchmark Plan, ufms.e2e_latency Table, Flink Benchmark Excluded (Beam Metaspace OOM), ufms.infra_bench_results Table, Karimov et al. 2018 (Berlin Streaming Benchmark), Per-Run Benchmark Protocol Contract

### Community 40 - "Community 40"
Cohesion: 0.52
Nodes (6): start(), status(), stop(), streamlit_down(), streamlit_up(), live_demo.sh script

### Community 41 - "Community 41"
Cohesion: 0.43
Nodes (6): fetch_data(), is_pareto(), main(), query(), Cost per engine×algo (window=300 measured runs) joined to per-engine     p99 lat, Return bool array marking Pareto-optimal points (min x AND min y).

### Community 42 - "Community 42"
Cohesion: 0.43
Nodes (6): colorbar_fig(), fill_colors(), q(), Streamlit live dashboard: Kafka -> Spark -> Doris (live_cells / live_metrics), r, render(), Series

### Community 43 - "Community 43"
Cohesion: 0.48
Nodes (6): download_batch(), list_parquet_keys(), main(), make_s3_client(), Path, Download parquet files from s3://stackie/{folder_000,001,002} in batches, insert

### Community 44 - "Community 44"
Cohesion: 0.38
Nodes (6): decode_parquet(), flush(), main(), Path, Convert base64 parquet shards → Parquet using UFMS protobuf schema.  Each row in, Decode one shard; return (matched_records, skipped_count).

### Community 45 - "Community 45"
Cohesion: 0.33
Nodes (5): main(), Python + confluent-kafka baseline top-K consumer. Single process on stackie1. No, run(), get_windows(), All (window_start, window_end) pairs whose interval contains time t (epoch s).

### Community 46 - "Community 46"
Cohesion: 0.70
Nodes (4): group(), load_all(), main(), med()

### Community 48 - "Community 48"
Cohesion: 0.70
Nodes (4): DASK_SCHEDULER, one_run(), say(), dask_sweep.sh script

### Community 49 - "Community 49"
Cohesion: 0.50
Nodes (3): main(), sh(), CompletedProcess

### Community 50 - "Community 50"
Cohesion: 0.60
Nodes (4): export(), main(), Path, Export Doris gps_raw slice to partitioned CSV files for use by CSV-based produce

### Community 51 - "Community 51"
Cohesion: 0.60
Nodes (4): build_spark(), main(), Real-time demo pipeline: Kafka -> Spark Structured Streaming -> Doris.  Unlike e, run()

### Community 52 - "Community 52"
Cohesion: 0.60
Nodes (4): build_spark(), main(), PySpark Structured Streaming top-K with pluggable sketch.  Driver-side window st, run()

### Community 53 - "Community 53"
Cohesion: 0.83
Nodes (3): fetch_cost_per_1m(), main(), query()

### Community 60 - "Community 60"
Cohesion: 0.67
Nodes (3): Datar et al. 2002 (Exponential Histogram), Papapetrou et al. 2015 (ECM-Sketch), ECM-Sketch (sliding-window summary)

## Knowledge Gaps
- **75 isolated node(s):** `DataFrame`, `baseline_snapshot.sh script`, `SPARK_HOME`, `FLINK_HOME`, `PATH` (+70 more)
  These have ≤1 connection - possible missing edges or undocumented components.
- **18 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Why does `WindowSketchProcess` connect `PyFlink TopK Engine` to `Community 36`?**
  _High betweenness centrality (0.120) - this node is a cross-community bridge._
- **Why does `PyFlink DataStream Engine` connect `Benchmark Angles & Algorithms` to `PyFlink TopK Engine`?**
  _High betweenness centrality (0.106) - this node is a cross-community bridge._
- **Why does `make_sketch()` connect `Community 36` to `Count-Min Sketch`, `Misra-Gries Sketch`, `Streaming Simulation (archive)`, `Community 45`, `Lossy Counting Sketch`, `Space-Saving Sketch`, `Community 23`, `Community 24`?**
  _High betweenness centrality (0.102) - this node is a cross-community bridge._
- **What connects `Benchmark: Pure Python vs PySpark on top-300 vehicles by GPS count. Measures thr`, `Generator — yields (t, cell) in time order, one row at a time.     Fetches day-b`, `Compare each algo vs exact. Returns {algo: {p_at_k, are, windows}}.` to the rest of the system?**
  _182 weakly-connected nodes found - possible documentation gaps or missing edges._
- **Should `Thesis & Infra Concepts` be split into smaller, more focused modules?**
  _Cohesion score 0.05603864734299517 - nodes in this community are weakly interconnected._
- **Should `Flink Java Types` be split into smaller, more focused modules?**
  _Cohesion score 0.13949579831932774 - nodes in this community are weakly interconnected._
- **Should `Flink TopK Job (Java)` be split into smaller, more focused modules?**
  _Cohesion score 0.12473118279569892 - nodes in this community are weakly interconnected._