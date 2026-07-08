# Benchmark Plan: Streaming Data Platform (Lambda vs Lakehouse)

Head-to-head benchmark of the two storage architectures in [architectures.md](architectures.md),
on the same Kafka bus-GPS stream and the same 3-node cluster. This is the executable form of
the thesis roadmap (`thesis_report` Ch9, `sec:future-lakehouse-bench`).

## Question

For a streaming telemetry workload on a fixed cluster, how do a **Lambda architecture**
(Doris speed layer + RustFS batch master, served by Doris) and a **lakehouse**
(Iceberg on RustFS via a Gravitino catalog) compare on ingest throughput &
freshness, query latency, storage footprint, and resilience & schema evolution, and which
streaming engine (Spark / Flink) best feeds each?

## Dataset

Real production **UFMS bus-GPS telemetry**: 1.002 billion GPS events from 3,077 Ho Chi Minh
City buses, Jan--Jun 2025, stored in Doris `stackie.gps_raw`. Each event is keyed by
`vehicle` and carries (JSON, ~300 bytes/event):

- `vehicle`, `driver`, `event_date`, `datetime` (epoch **seconds**, not ms)
- `speed`, `heading`, `x` (**longitude**), `y` (**latitude**), `z`  *(x/y are lon/lat, NOT the GIS order)*
- booleans `ignition`, `aircon`, `door_up`, `door_down`, `sos`, `working`; `analog1/2`

The producer stamps `emit_t` (wall-clock at send) for freshness/latency measurement.
Processing aggregates per **H3 resolution-8** cell over a 300s window sliding every 10s
(~5,000 relevant cells over the HCMC area).

**Reproducible slices** (filter `gps_raw` by `event_date`; pre-exported to 12 partitioned
CSV files under `data/<slice>/` for deterministic replay):

| Slice  | Filter                      | Vehicles | Rows       |
|--------|-----------------------------|----------|------------|
| small  | `2025-06-20`                | 5        | ~86 K      |
| medium | `2025-06-16 .. 2025-06-22`  | 50       | 1,095,348  |
| large  | `2025-06-01 .. 2025-06-30`  | all      | ~30 M+     |

The **medium** slice is the primary benchmark workload; the **large** slice stresses
sustained ingest and storage footprint.

## Fixed workload & cluster

- **Stream**: `engines/producer/producer.py` replays a slice (default **medium**, see
  Dataset) into Kafka `ufms.telemetry` (12 partitions, RF=3, zstd), keyed by `vehicle`.
- **Process**: PySpark 3.5 Structured Streaming and PyFlink 1.20.1. All compute per-cell
  windowed aggregates (W=300s, S=10s).
- **Cluster**: stackie1/2/3 (8 vCPU, 15 GiB each). Per-engine service isolation (only the
  engine under test is up). Warm-up 60s, steady-state 300s, n>=3 reps, report mean +/- sd.

## Architectures under test (sinks)

| Leg | Engine | Sink connector | Target |
|-----|--------|----------------|--------|
| Lambda (speed) | Spark | `spark-doris-connector-spark-3.5:26.0.0` (`format("doris")`) | Doris `ufms.platform_cells_speed` |
| Lambda (speed) | Flink | `flink-doris-connector-1.20:26.0.0` (`'connector'='doris'`) | Doris `ufms.platform_cells_speed` |
| Lakehouse | Spark | Iceberg Spark runtime (`iceberg-spark-runtime-3.5`) | RustFS S3A (`stackie1:9000`), Gravitino REST catalog |
| Lakehouse | Flink | Iceberg Flink runtime (`iceberg-flink-runtime-1.20`) | RustFS S3A, Gravitino REST catalog |

The Lambda leg additionally runs a **batch layer** (`engines/spark/land_raw.py` lands raw
Parquet to `s3a://stackie/lambda/raw`; `engines/spark/batch_recompute.py` recomputes the batch
views into Doris `ufms.platform_cells_batch`) and a **serving view** (`ufms.platform_cells`
UNIONs batch + speed). The lakehouse leg writes only the streaming sink.

**Implementation policy:** all jobs are written in **PySpark / PyFlink** (Python APIs) and
write through the **native connectors** above (spark-doris-connector, flink-doris-connector,
Iceberg). **No raw HTTP Stream Load.** Both legs use a Spark/Flink
DataFrame/DataStream writer, so the comparison is symmetric. The parameterised sink jobs are
`engines/spark/lakehouse_sink.py` and `engines/flink/lakehouse_sink.py`
(`--sink doris|iceberg`).

## Platform bring-up

Connector versions are pinned to the latest stable releases compatible with the cluster
(**Spark 3.5.8 / Scala 2.12 / Hadoop 3.3.4 / Java 17**, **Flink 1.20.1**):

| Component | Spark 3.5 (Scala 2.12) | Flink 1.20 |
|--------|------------------------|------------|
| Iceberg | `iceberg-spark-runtime-3.5_2.12:1.11.0` (+ `iceberg-aws-bundle:1.11.0`) | `iceberg-flink-runtime-1.20:1.11.0` |
| Doris   | `spark-doris-connector-spark-3.5:26.0.0` | `flink-doris-connector-1.20:26.0.0` |
| Kafka (Flink) | n/a | `flink-sql-connector-kafka:3.4.0-1.20` |
| Catalog | Apache **Gravitino 1.2.1** Iceberg REST service (`stackie1:9181/iceberg/`) | same |

**Scope: Doris + Iceberg only**, on both engines. Delta Lake and Apache Hudi were evaluated and
dropped: neither commits to RustFS through **Flink** (Hudi's commit protocol never completes
against the RustFS S3 endpoint; Delta-Flink needs a built `sbt flink/assembly` and still does not
terminate a bounded write). To keep a symmetric {Spark, Flink} x {Doris, Iceberg} matrix they are
excluded. Iceberg sits behind the Gravitino REST catalog; Doris is the warehouse / Lambda serving
store. (Gravitino's Iceberg REST is on port **9181** — 9001 is RustFS's console.)

One-time setup, then per-architecture bring-up (all scripts run from a host with root SSH to
the nodes, e.g. stackie1):

```
bash cluster/stage_lakehouse.sh        # download + distribute jars to all nodes, push spark-defaults
bash cluster/install_gravitino.sh      # install Gravitino 1.2.1 + configure Iceberg REST (port 9181)
mysql -h stackie1 -P 9030 -u root -p < doris/create_tables.sql   # platform_cells_{speed,batch} + view

bash cluster/bringup.sh start lambda      # chrony, kafka, doris, rustfs, spark, flink
bash cluster/bringup.sh start lakehouse   # chrony, kafka, rustfs, gravitino, spark, flink (doris down)
bash cluster/bringup.sh status            # systemd states + spark/flink jps + Iceberg-REST ping
```

`stage_lakehouse.sh --check` reports which jars are present without changing anything.

## Smoke tests (Phase 0 gate)

`bench/smoke_platform.py` proves every component and an end-to-end path per architecture works
before any benchmark axis runs. It produces synthetic HCMC GPS events into a dedicated
`ufms.smoke` topic (no dependency on Doris-as-source or CSV slices), so it runs under any
bringup profile. Run **on stackie1**:

```
uv run python bench/smoke_platform.py --arch components          # kafka, rustfs(boto3), doris, gravitino-rest
uv run python bench/smoke_platform.py --arch lakehouse --all     # spark+flink x {doris,iceberg}
uv run python bench/smoke_platform.py --arch lambda              # speed -> batch -> serving view
```

Each leg prints PASS/FAIL with `rc` + rows written (read back via `bench/lake_read.py` for the
lakehouse Iceberg, via `SELECT COUNT(*)` for Doris). A green smoke run is the precondition for
the four axes below.

## Metric axes & how measured

Conventions used below: `emit_t` = producer wall-clock at send (stamped by
`engines/producer/producer.py`, run with `PRODUCER_REALTIME=1` so event time = wall-clock).
All wall-clocks come from one node (stackie1) or NTP-coherent nodes (offsets ~10--100 us),
so millisecond deltas are valid. Each cell is `n>=3` reps; report `mean +/- sd` and the
named percentiles. Scripts marked **(reuse)** exist; **(new)** must be built.

---

### Axis 1 -- Ingest throughput & freshness

**1a. Sustained write rate (`write_rps`).** Rows per second the sink durably commits while
the producer holds a fixed input rate.
- **Unit:** rows/s.
- **Formula:** `write_rps = (rows(t1) - rows(t0)) / (t1 - t0)` over the 300 s steady-state
  window. `rows(t)` = committed row count, sampled every 2 s: Doris `SELECT COUNT(*)`;
  lakehouse `SELECT COUNT(*)` on the latest snapshot (or sum of Parquet `record_count` in
  the manifest/commit metadata).
- **Pass test:** `write_rps >= input_rps` (sink keeps up). The largest input rate at which
  this still holds is the **sustainable ingest rate**.

**1b. Consumer lag.** Backlog the engine has not yet consumed.
- **Unit:** records (and seconds = lag / input_rps).
- **Source:** `kafka-consumer-groups.sh --describe --group <g>` LAG column, or the engine's
  own metric (`numRecordsLag`), sampled every 2 s. A flat-zero lag confirms steady state.

**1c. Freshness (end-to-end visibility latency).** Time from event emit to the result being
query-visible -- the metric that actually separates a warehouse from a lakehouse, because a
warehouse commits on Stream Load while a lakehouse only exposes data on snapshot/commit.
- **Unit:** ms. Report **p50 / p95 / p99**.
- **Formula:** `freshness_ms = query_visible_wallclock - emit_t`, where a probe writes a
  sentinel / reads `MAX(window_end)` in a tight poll loop and records the wall-clock at which
  a just-emitted window first appears. Doris: visible right after the connector's Stream Load
  commit. Lakehouse: visible only after the table-format commit, so freshness ~= the commit
  interval (Iceberg snapshot, Delta log entry, Hudi delta-commit) -- the configured commit
  cadence is the knob and must be disclosed.

**Scripts:** `bm_kafka_spark/bench_spark.py` **(reuse)** for the Kafka->engine->sink rate /
batch durations; `bm_kafka_spark/bench_doris.py` **(reuse)** for the sink-side row rate;
`bench/freshness_probe.py` **(new)** for the poll-and-match `emit_t -> visible` latency.
**Protocol:** producer at each `rate in {3k,10k,20k,100k}`, warm-up 60 s, steady-state 300 s.

---

### Axis 2 -- Query latency

Wall-clock to answer a fixed query set, measured **cold** (caches cleared / first touch),
**warm** (repeated), and **under-write** (queries issued while the ingest job is live).
- **Unit:** ms per query; suite total in s.
- **Metrics:** per-query **p50 / p95 / p99** and **mean** over the rep count; suite total
  time; and `delta_under_write = latency_under_write - latency_cold` (the read-under-write
  penalty, ms).
- **Query set (Q1--Q3):**
  - **Q1 latest-window point lookup** -- `SELECT * WHERE window_end = <max>` (serving hot path).
  - **Q2 range scan** -- last 1 h of windows, filtered + ordered.
  - **Q3 heavy aggregate** -- busiest cells over a day (`GROUP BY cell ORDER BY SUM(cnt)`),
    a join-free decision-support style query.
- **Execution:** Doris via MySQL protocol (`mysql -h stackie1 -P 9030`); lakehouse via
  PySpark SQL over the Iceberg/Delta/Hudi catalog on RustFS (optionally Trino). Same SQL,
  same data, same node.

**Scripts:** `bench/query_latency.py` **(new)** -- runs Q1--Q3 x {cold, under-write} x reps,
times each with a monotonic clock, emits percentiles. **Baseline:** the static-data TPC-DS
SF=100 numbers in `thesis_report/.../serving-storage.tex` (Doris ~156 s vs Iceberg/Spark
~6.1 ks) anchor the cold-query gap.

---

### Axis 3 -- Storage footprint

On-disk size of a table after ingesting a **fixed slice** (medium, then large), per format
and codec.
- **Units:** GiB (on-disk), ratio (compression), bytes/row, % (metadata overhead).
- **Metrics:**
  - `footprint_gib` -- total on-disk bytes of data files.
  - `compression_ratio = raw_json_bytes / on_disk_bytes` (raw = ~300 B x rows).
  - `bytes_per_row = on_disk_bytes / rows`.
  - `metadata_overhead_pct = metadata_bytes / data_bytes` (lakehouse only: Iceberg
    manifests/manifest-lists, Delta `_delta_log`, Hudi `.hoodie` timeline).
- **Measurement:** Doris `SHOW DATA FROM ufms.<table>` (FE-reported size) cross-checked with
  BE `du`. Lakehouse: sum object sizes under the table prefix on RustFS via **boto3**
  `list_objects_v2` paginated `Size` sum (the `mc` client is not installed), split into data
  (Parquet) vs metadata (Iceberg manifests / Delta `_delta_log` / Hudi `.hoodie`).

**Scripts:** `bench/storage_footprint.py` **(new)** -- after a fixed-slice ingest, query
`SHOW DATA` + RustFS object sizes, compute the metrics above per (sink, codec).

---

### Axis 4 -- Resilience & schema evolution

**4a. Fault recovery.** Inject a fault mid-stream at a sustained rate; measure how the sink
recovers.
- **Units:** s (recovery time), % (throughput drop), records (peak lag), ms (latency spike).
- **Metrics:** `recovery_s` = wall-clock from fault injection until `write_rps` returns to
  baseline and lag falls back under threshold (<=100 records); `throughput_drop_pct`;
  `peak_lag_records`; `max_latency_spike_ms`. Sampled every 2 s.
- **Faults:** Spark-worker kill, Flink-TaskManager kill, Kafka-broker kill, and `netem`
  link delay/loss on broker nodes.

**4b. Schema evolution.** Add a nullable column to the sink table while ingest runs.
- **Units:** ms (change latency), s (reader downtime).
- **Metrics:** `schema_change_ms` = wall-clock to apply `ALTER ... ADD COLUMN`;
  `reader_downtime_s` = time during which Q1 errors or blocks; plus a boolean
  `old_snapshot_readable`. Contrast Doris light schema change (online, no data rewrite) with
  Iceberg/Delta/Hudi metadata-only evolution (new schema id; old Parquet files untouched).

**Scripts:** `bench/run_fault_recovery.sh` **(reuse)** (worker/TM kill, 2 s sampling),
`bench/run_net_latency.sh` + `bench/net_probe.py` **(reuse)** (netem; transport p50/p95/p99,
ms); `bench/schema_evolution.py` **(new)** for 4b.

---

### Metrics summary

| Axis | Metric | Unit | Stat | Script | `infra_bench_results` col |
|------|--------|------|------|--------|---------------------------|
| 1 | sustained write rate | rows/s | mean | bench_spark.py / bench_doris.py (reuse) | `write_rps` |
| 1 | consumer lag | records | mean/peak | kafka-consumer-groups (reuse) | `lag_records` |
| 1 | freshness | ms | p50/p95/p99 | freshness_probe.py (new) | `freshness_p50/p95/p99_ms` |
| 2 | query latency (cold/warm/under-write) | ms | p50/p95/p99, mean | query_latency.py (new) | `query_p50/p95/p99_ms` |
| 2 | read-under-write penalty | ms | mean | query_latency.py (new) | `query_delta_uw_ms` |
| 3 | on-disk footprint | GiB | -- | storage_footprint.py (new) | `footprint_gib` |
| 3 | compression ratio | x | -- | storage_footprint.py (new) | `compression_ratio` |
| 3 | metadata overhead | % | -- | storage_footprint.py (new) | `meta_overhead_pct` |
| 4 | recovery time | s | mean | run_fault_recovery.sh (reuse) | `recovery_s` |
| 4 | throughput drop | % | mean | run_fault_recovery.sh (reuse) | `tput_drop_pct` |
| 4 | transport latency under netem | ms | p50/p95/p99 | run_net_latency.sh + net_probe.py (reuse) | `net_p50/p95/p99_ms` |
| 4 | schema-change latency | ms | mean | schema_evolution.py (new) | `schema_change_ms` |
| 4 | reader downtime on schema change | s | mean | schema_evolution.py (new) | `reader_downtime_s` |

## Experiment matrix

```
sink        in {doris-spark, doris-flink, iceberg-spark, iceberg-flink}
rate        in {3k, 10k, 20k, 100k} events/s          (axis 1)
query       in {latest-window, range-scan, aggregate} x {cold, under-write}  (axis 2)
codec       in {zstd, lz4}                             (axis 3)
fault       in {none, worker-kill, broker-kill, netem} (axis 4)
schema      in {static, add-nullable-col}              (axis 4)
```

## Build vs reuse

**Reuse (exists):**
- Producer `engines/producer/producer.py`; Doris speed-layer pipeline `bm_kafka_spark/bench_spark.py`,
  sink-throughput `bm_kafka_spark/bench_doris.py`.
- Resilience: `bench/run_fault_recovery.sh`, `bench/run_net_latency.sh`, `bench/net_probe.py`.
- Connector jars: staged on all nodes by `cluster/stage_lakehouse.sh` and mirrored in
  `src/stackie/utils.py` `SPARK_JARS_PACKAGES` (Iceberg pinned version).
- Parameterised sink jobs (Spark + Flink), Lambda batch layer, read-back, and the smoke
  gate: `engines/spark/lakehouse_sink.py`, `engines/flink/lakehouse_sink.py`,
  `engines/spark/{land_raw,batch_recompute}.py`, `bench/lake_read.py`, `bench/smoke_platform.py`.
- Catalog: `cluster/install_gravitino.sh` (Gravitino 1.2.1 Iceberg REST); bring-up profiles in
  `cluster/bringup.sh`.

**Build (missing):**
- Freshness probe (emit_t -> query-visible) and query-latency-under-write driver.
- Storage-footprint collector (Doris `SHOW DATA` + boto3 `list_objects_v2` sum).
- Schema-evolution micro-benchmark; axis aggregation + `bench/viz_*` figures.

## Result storage

Platform-only table **`ufms.platform_results`** (one row per run; `infra_bench_results` is
the older component-tuning table and is NOT used here). Keys + dims:
`run_id, arch, sink, engine, codec, rate_rps, fault, schema_mode, slice, dataset`. The
`dataset` dim distinguishes the two output shapes: `aggregated` (windowed H3-cell rows,
run_ids `plat_*`/`shared_*`) vs `raw` (event pass-through, run_ids `rawplat_*`/
`rawstatic_*`/`rawscale_*`; the loader derives it from the run_id prefix). Metric columns
(see the metrics summary): `write_rps, lag_records, freshness_p50/p95/p99_ms,
query_p50/p95/p99_ms, query_delta_uw_ms, footprint_gib, compression_ratio, bytes_per_row,
meta_overhead_pct, recovery_s, tput_drop_pct, net_p50/p95/p99_ms, schema_change_ms,
reader_downtime_s`. Load from disk with `bench/load_platform_results.py` (globs
`results/platform/*/summary.csv` + `*/schema.csv`; full rebuild = TRUNCATE then reload);
figures + the raw-vs-aggregated head-to-head CSV by `bench/viz_platform.py`.

## Phases

0. **Bring-up + smoke (gate):** run `cluster/stage_lakehouse.sh`, `cluster/install_gravitino.sh`,
   `doris/create_tables.sql`, then `cluster/bringup.sh start {lambda|lakehouse}`; `bench/smoke_platform.py`
   must pass for both architectures (see "Platform bring-up" / "Smoke tests").
1. Axis 1 (ingest throughput + freshness) across sinks x rates.
2. Axis 2 (query latency, cold + under-write).
3. Axis 3 (storage footprint).
4. Axis 4 (resilience + schema evolution).
5. Aggregate -> `infra_bench_results`; figures; fold numbers into the thesis eval chapter.

## Raw-data extension (executed 2026-07-02/03) — numbers SUPERSEDED by the 2026-07-08 DDL-parity re-run below

The four axes above measure the **aggregated** output shape (windowed H3-cell rows). A
second pass measures the **raw** shape: `--raw` pass-through in both sink jobs (one
committed row per input event: vehicle/event_t/speed/x/y[/emit_t]), because raw master
data is what dominates disk and IO at scale, and because the aggregated shape is
aggregation-bounded (~1e2 rows/s output) and cannot separate the stores on throughput.

- Axis 1 raw: `RAW=1 bench/run_platform.sh` (`rawplat_*` run_ids, 4 sinks x 4 rates x n=3).
- Static axes raw: `bench/run_raw_static.sh` — footprint + query (`--raw` query set:
  vehicle-track / range / per-vehicle aggregate) + schema on ONE identical 879k-row raw
  dataset in fresh tables (`bench/build_shared_dataset.py --window-s -1`).
- Scale validity: `bench/run_raw_scale.sh` repeats footprint + query on the large slice
  (`data/large`, 3,867,642 rows after the HCMC bbox filter, 189 vehicles / 30 days) —
  `rawscale_*` run_ids, `DORIS_ONLY=1` re-runs just the doris leg.
- Axis 4a raw is skipped (fault recovery is data-shape-invariant; measured on aggregated).
- **Result: on raw data Doris wins every LATENCY axis, robustly across a 4.4x size step**
  (throughput tie ~20k rows/s; freshness 2.6 vs 4.4s; query 25-260x at both 879k and 3.9M;
  schema 34 vs 363ms). **Footprint has NO fixed winner — it is data-composition-dependent:**
  doris 4.2 B/row vs iceberg 8.8 on the dense idle-heavy medium slice (median per-vehicle
  gap 10s, median coordinate delta = 0 -> key-sorted runs compress to ~nothing), but doris
  10.6 vs iceberg 8.3 on the sparser large slice (gap 20s, coordinates change every row).
  Parquet is the stable encoder (8.3-8.8 across compositions); doris swings (4.2-10.6).
  Iceberg query latency is fixed-overhead-bound (Spark SQL planning + object-store round
  trips), NOT scan-bound at this range: it *improved* 8.0s -> 4.2s at 4.4x the rows.
  See `sec:eval-platform` + `fig:eval:plat-scale` in the thesis.
- **Composition control (2026-07-03, `bench/run_raw_followup.sh`):** whole-vehicle 897k
  subset of the large slice (same size as the dense medium set, sparse cadence preserved;
  `build_shared_dataset.py --stage subset`) -> doris 11.2 vs iceberg 9.1 B/row. Same size,
  same footprint as the 3.9M sparse set -> **density follows composition, not size; confound
  closed.**
- **Raw under-write (same script):** Q1-Q3 cold then under live 10k events/s raw ingest
  (fresh 879k tables + streaming sink): iceberg +255-1115ms (+3-11%); doris deltas negative
  (cache warming > write interference) = no measurable penalty.
- **Raw schema 4b re-run with fixed probe** (`schema_evolution.py --raw`, probes the
  vehicle-track query instead of the aggregated-only `window_end`): zero reader downtime on
  raw for BOTH stores (doris 38ms / iceberg 336ms change latency); previous raw downtime
  numbers were probe artifacts.
- **Longevity (2026-07-03, `bench/run_raw_longevity.sh` + `longevity_sampler.py`):** 90 min
  sustained raw ingest per store (~7.9k committed rows/s, 43.0M rows). Iceberg: linear debt
  (10,441 data files, 1,066 snapshots), freshness steady ~2s, metadata 0.65%; maintenance
  (`iceberg_maintain.py --table`, 8-minute job) repaid 10.0 -> 4.8 B/row and 1,078 -> 1
  snapshots. Doris: freshness steady ~1s, density settles ~9 B/row, zero operator action.
  The lakehouse cost at this timescale is operational (scheduled maintenance compute), not
  freshness/metadata degradation. Caveat: medium slice looped ~49x, so absolute densities
  are not comparable to the static sets. Figures: `eval_platform_longevity`,
  `eval_platform_query_raw_uw`, `eval_platform_scale` (composition bars).

## Report conventions (2026-07-03 decisions)

- **Footprint comparisons in the thesis are lz4-only** (both stores at an explicitly fixed
  lz4 codec: doris `"compression"="LZ4"`, iceberg `write.parquet.compression-codec=lz4`);
  `bench/run_raw_fp_lz4.sh` produced the `rawlz4{dense,comp,scale}_fp_*` runs. Under lz4
  doris wins ALL raw datasets (8.3/11.9/11.3 vs iceberg 12.8/13.5/12.8 B/row; composition
  sets the margin, not the winner) and iceberg keeps the aggregated win (60.5 vs 112.6).
  The zstd-era numbers (doris 4.2 dense, iceberg edging sparse) remain in platform_results
  but are not compared in the report.
- **Flink is excluded from all thesis text and visualizations** (viz_platform.py filters
  engine='spark'); the flink benchmark data stays in platform_results and results/ dirs
  untouched. The report's platform comparison is Spark-fed {Doris vs Iceberg}; the engine
  study is Spark vs Python.

## DDL parity & raw re-run (2026-07-08 decisions)

The pre-2026-07-08 raw runs compared a Doris table with `DUPLICATE KEY(vehicle,event_t)`
(intrinsic key sort + zone maps) + `HASH(vehicle) BUCKETS 4` against an **unpartitioned,
unsorted** Iceberg heap, and read Doris freshness from a second-precision `DATETIME` while
Iceberg kept microseconds. That is a layout/measurement asymmetry, so the raw DDLs were
aligned and ALL raw campaigns re-run (Spark legs only). The 2026-07-02/03 raw numbers are
**superseded**; they survive in `ufms.platform_results_prepart_20260708` (+
`results/platform_results_prepart_20260708.tsv.gz`) and the old run dirs in
`results/platform/_archive_prepartition/`.

Canonical raw DDLs (both stores day-partitioned on a derived event-time column, both
key-sorted; `event_t` stays BIGINT epoch-seconds for the query set):

```sql
-- Doris (variant A = streaming, has emit_t; variant B = bulk, drops it)
CREATE TABLE <t> (
  vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL,
  speed double NULL, x double NULL, y double NULL, emit_t datetime(3) NULL
) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt)
AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) ()
DISTRIBUTED BY HASH(vehicle) BUCKETS 4
PROPERTIES('replication_num'='1','compression'='ZSTD');   -- LZ4 for fp runs

-- Iceberg (Gravitino REST catalog)
CREATE TABLE iceberg.ufms.<t> (
  vehicle STRING NOT NULL, event_t BIGINT NOT NULL, event_ts TIMESTAMP NOT NULL,
  speed DOUBLE, x DOUBLE, y DOUBLE [, emit_t TIMESTAMP]
) USING iceberg PARTITIONED BY (days(event_ts)) TBLPROPERTIES (<bounded-metadata+codec>);
ALTER TABLE <t> WRITE ORDERED BY vehicle, event_t;         -- mirrors the doris key sort
```

Parity details:
- `event_dt`/`event_ts` = `event_t` as timestamp, derived at write time by the sinks
  (`engines/spark/lakehouse_sink.py`) and loaders (`bench/build_shared_dataset.py`);
  one extra stored column on BOTH sides, counted in bytes/row. Doris day boundaries are
  session-local, Iceberg `days()` is UTC (±1 partition at +07:00) — disclosed.
- `emit_t` is now `datetime(3)`; `bench/freshness_probe.py` reads doris at ms via
  `FLOOR(UNIX_TIMESTAMP(..)) + MICROSECOND(..)/1e6` (previously whole-second quantized —
  biased the doris freshness numbers). Verified: spark-doris-connector preserves ms.
- Raw Q1/Q2 (`bench/query_latency.py`) additionally filter on the partition column with a
  LITERAL cutoff resolved untimed per invocation (scalar subqueries cannot prune at plan
  time). **Under-write runs MUST pass `--cutoff <epoch>` (same value to cold + uw passes)**
  so both passes time the identical `[cutoff, cutoff+3600)` window: with realtime ingest a
  floating MAX(event_t)-3600 window swallows every live row and the "penalty" measures
  result-set growth + client fetch, not interference (the 2026-07-03 doris "no penalty"
  was even worse — that run's sink had crashed, per the archived followup log). Pinned
  verdict (2026-07-09): iceberg +0.2–0.9 s/query; doris −18 to +32 ms.
- Schema-evo ALTER aligned: both stores `ADD COLUMN bench_evo INT` (doris previously added
  `DEFAULT '0'`), and the rawstatic schema probes now pass `--raw` (the old aggregated
  `window_end` probe on raw tables measured a permanent error, not downtime).
- Iceberg raw DDL declares `NOT NULL` on vehicle/event_t/event_ts (matches doris); writers
  coalesce nullability before the DSv2 write. `write.distribution-mode` is left at the
  sorted-table default (range).
- Doris ZSTD myth resolved: FE `default_compression_type=ZSTD`; explicit ZSTD is valid and
  simply not echoed by SHOW CREATE. `bench/footprint_codec_doris.sh` header corrected.
- Not re-run: Flink legs (thesis excludes Flink; `engines/flink/lakehouse_sink.py` raw path
  is now schema-incompatible with the partitioned DDL — known limitation) and the aggregated
  campaigns (UNIQUE-KEY-vs-append semantics is an architectural difference, not DDL
  unfairness; aggregated tables/figures unchanged).

## Known limitations & operational notes (from bring-up)

- **Scope = {Spark, Flink} x {Doris, Iceberg}; Delta + Hudi dropped.** All four matrix cells
  are verified working. Delta Lake and Apache Hudi were evaluated on Flink and dropped: after
  extensive work (jars, s3a lock provider, JobManager checkpoint storage, a built Delta assembly
  jar) **Flink -> Hudi never completes a commit against RustFS** (initialises `.hoodie` but
  writes 0 data files / 0 commits — a Hudi-on-non-AWS-S3 wall), and **Flink -> Delta** brings a
  deep `delta-standalone`/`delta-kernel`/parquet4s/shapeless dependency chain and still does not
  terminate a bounded write. Spark can sink all formats, but to keep the matrix symmetric the
  study uses Doris + Iceberg only. See git history / memory for the full Flink-Delta/Hudi notes.
- **Flink -> Doris raw ingest is broken.** The flink-doris-connector finalises no Stream
  Load transactions under sustained per-event (`--raw`) load: the job submits and runs with
  no client-side error, but 0 rows commit and consumer lag grows to millions. The same
  connector sustains the aggregated shape. Raw Doris numbers therefore come from the Spark
  leg; disclosed in the thesis threats-to-validity.
- **Flink checkpoint storage = JobManager.** Flink Iceberg/Doris sinks commit on checkpoint;
  checkpointing to `s3a://` (RustFS) failed and stalled commits, so the jobs use
  `execution.checkpointing.storage = jobmanager` (in-heap) — reliable for the per-window state
  sizes here. This is what makes Flink -> Iceberg/Doris terminate and commit.
- **Cell-function asymmetry.** Spark uses real H3 res-8 (Python); the Flink leg uses a ~500 m
  SQL grid pseudo-cell, because a PyFlink H3 UDF needs the Beam/pemja path the thesis found
  unsustainable. Disclose this when comparing engines.
- **RAM co-tenancy (15 GiB nodes).** Doris + Spark + Flink + Gravitino cannot all run at once
  (OOM observed; the kernel killed doris-fe). Use `bringup.sh start {lambda|lakehouse}` so only
  the stores that leg needs are up (lakehouse keeps Doris down), and run one engine at a time
  under load.
- **Gravitino Iceberg REST is on port 9181** (not the usual 9001, which RustFS's console binds
  on every node).
- **Flink classpath.** Flink ships no Hadoop/AWS SDK; `stage_lakehouse.sh` copies
  `hadoop-client-api/runtime`, `hadoop-aws`, `aws-java-sdk-bundle`, and `iceberg-aws-bundle`
  into `/opt/flink/lib`. s3a creds reach the Iceberg S3FileIO via the Gravitino REST catalog
  config; `s3.*` + `flink.hadoop.fs.s3a.*` in `config.yaml` cover the Flink S3 plugin / Hadoop FS.
- **Disk.** `spark.eventLog` history under `/opt/spark/logs/events` grew to 21 GiB and filled
  the root FS (Doris BDB JE then refuses writes below 1 GiB free). Prune it or set
  `spark.eventLog.enabled false` before long runs.

## Threats to validity

- 3-node 15 GiB cluster: report relative comparisons within the cluster ceiling, not portable
  constants. Object-store (RustFS) and warehouse (Doris) share the same nodes, so storage
  isolation is imperfect; note it.
- Historical-replay timestamps (2025 events in 2026): freshness uses wall-clock `emit_t`, not
  `event_t`.
- Each connector has its own batching defaults; fix batch size / commit interval across legs
  for fairness, and disclose them.
