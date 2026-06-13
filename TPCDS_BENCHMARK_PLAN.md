# TPC-DS Scalability Benchmark Plan — Spark+Iceberg vs ClickHouse vs Doris

**Author**: Phan Quốc Khải
**Cluster**: stackie1, stackie2, stackie3 (3 nodes, 8 vCPU + 15 GiB RAM each, 500 GB SSD each, 1 Gbps LAN)
**Status doc owner**: `THESIS_MASTER_PLAN.md` (overall thesis). This file is the operational manual for the TPC-DS benchmark.
**Existing constraints**: All preflight blockers I1–I7 already CLOSED (see `INFRA_BENCHMARK_PLAN.md` §20). chrony LAN sync active, Doris BE `mem_limit = 9G` applied, RustFS S3 available.

---

## 0. How to use this file

1. Read after `THESIS_MASTER_PLAN.md` and `INFRA_BENCHMARK_PLAN.md`. This file covers a **separate benchmark** comparing analytical query engines (not streaming).
2. Every cluster mutation (new package install, new data on disk, new service running): user confirmation in chat. Document the exact command before running.
3. Smoke tests in §6 MUST pass before launching full sweep. Any query failing on any platform → either fix the query or drop it.
4. Checkpoint after each major phase (install, data-gen, load, smoke, full-run, reporting).
5. **Query parity is non-negotiable**: every query must produce semantically equivalent output across all 3 platforms, else it is dropped from the final report.

---

## 1. Goals

| Q | Audience | Metric |
|---|---|---|
| Q1 — *Which engine is fastest on analytical queries at each scale?* | reviewer | end-to-end query time (cold + warm) at SF=1, 10, 100 |
| Q2 — *How does each engine scale with data size?* | reviewer | log-log throughput plot, scalability coefficient per query |
| Q3 — *Which queries does each engine handle and which require rewrite?* | engineer | parity matrix (query × engine) |
| Q4 — *What is the storage cost per engine?* | engineer | bytes on disk per scale factor |
| Q5 — *Operational ergonomics — install + data load + query submission* | engineer | LOC + dev-hours to bring up |

**Non-goals**:
- Comparing > 3 engines (no Trino / Snowflake / BigQuery).
- TPC-DS *power* run with the formal mqph/qphdc score (out of scope for thesis).
- Concurrency / multi-tenant testing (single-query at a time only).
- Optimiser-level tuning beyond default + 1 documented tuning per engine.

---

## 2. Scope and platforms

### 2.1 Engines under test

| Engine | Version (target) | Storage | Catalog | Compute deployment |
|---|---|---|---|---|
| Spark + Iceberg | Spark 3.5.x, Iceberg 1.5+ | Parquet on RustFS S3 (bucket `tpcds`) | Spark Catalog (Hadoop/Hive metastore on local) | stackie1 master, workers on stackie1/2/3 |
| ClickHouse | 24.x latest stable | Native MergeTree on local disk | built-in | TBD (single-node on stackie1 OR distributed 3-node) |
| Doris | 4.0.5-rc01 (already installed) | Native columnar on BE | built-in | FE on stackie1, BE on stackie2 + stackie3 |

**Decision needed** (block A1, see §15): ClickHouse single-node vs 3-node distributed. Recommended: 3-node distributed using replicated MergeTree, to match Doris+Spark distributed setups.

### 2.2 TPC-DS scale factors

Target three scales for log-scale plotting:

| Scale | Dataset size | Disk required (raw Parquet, all 3 engines combined) | Generation time |
|---|---|---|---|
| SF=1 | ~1 GB | ~6 GB | ~5 min |
| SF=10 | ~10 GB | ~60 GB | ~30 min |
| SF=100 | ~100 GB | ~600 GB | ~5 hours |

**Disk budget check**: cluster has 3 × 500 GB = 1.5 TB total. SF=100 across all 3 engines = ~600 GB raw + ~200 GB working/temp space = feasible but tight. SF=300 not feasible without per-engine staging. Recommend stop at SF=100 unless disk freed.

### 2.3 Queries

Reference: TPC-DS v3 query set, 99 primary numbered templates. Several have a/b variants:
- **Suffixed `b` queries (Q14b, Q23b, Q24b, Q39b, etc.)**: SKIP. They differ from the `a` variant by an outer-join orientation or a small clause and are not all platforms' test sets.
- **Suffixed `a` queries (Q14a, Q23a, Q24a, Q39a, etc.)**: keep; treat as the canonical for that number.
- If only one variant is found in upstream repos, take whichever is there (usually `a`).

Final inventory: **99 primary queries (Q1–Q99)** with the `a` variant where applicable. Drop count expected after smoke test: typically 5–15 due to platform-specific SQL incompatibilities (window function differences, `CUBE/ROLLUP` differences, recursive CTEs, etc.).

---

## 3. Infrastructure setup (one-time, before any data load)

### 3.1 Iceberg integration on existing Spark cluster

Spark 3.5.x already installed; add Iceberg connector.

```bash
# On stackie1 (driver host):
SPARK_HOME=/opt/spark
cd $SPARK_HOME/jars
# Download Iceberg runtime jar matching Spark 3.5
wget https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar
# Copy to stackie2/3 worker /opt/spark/jars/ as well
for n in stackie2 stackie3; do scp iceberg-spark-runtime-*.jar $n:/opt/spark/jars/; done
```

Configure `spark-defaults.conf`:
```
spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions
spark.sql.catalog.iceberg=org.apache.iceberg.spark.SparkCatalog
spark.sql.catalog.iceberg.type=hadoop
spark.sql.catalog.iceberg.warehouse=s3a://tpcds/iceberg
spark.hadoop.fs.s3a.endpoint=http://stackie1:9000
spark.hadoop.fs.s3a.access.key=stackie
spark.hadoop.fs.s3a.secret.key=Stackie@DATN253
spark.hadoop.fs.s3a.path.style.access=true
spark.hadoop.fs.s3a.connection.ssl.enabled=false
```

Create RustFS bucket: `mc mb stackie-s3/tpcds` (configure mc alias first).

### 3.2 ClickHouse install (3-node distributed)

```bash
# On each of stackie1/2/3:
sudo apt-get install -y apt-transport-https ca-certificates curl gnupg
curl -fsSL 'https://packages.clickhouse.com/rpm/lts/repodata/repomd.xml.key' | sudo gpg --dearmor -o /etc/apt/keyrings/clickhouse-keyring.gpg
ARCH=$(dpkg --print-architecture)
echo "deb [signed-by=/etc/apt/keyrings/clickhouse-keyring.gpg arch=${ARCH}] https://packages.clickhouse.com/deb stable main" \
    | sudo tee /etc/apt/sources.list.d/clickhouse.list
sudo apt-get update
sudo apt-get install -y clickhouse-server clickhouse-client
```

Config for 3-node cluster (in `/etc/clickhouse-server/config.d/cluster.xml`):
- Define `tpcds_cluster` with 3 shards, no replication (matches storage budget)
- OR 3 shards × 2 replicas if disk allows (test with smaller scale first)
- Network: bind to internal IPs (use the 103.75.x.x addresses from CLAUDE.md)
- ZooKeeper (or ClickHouse Keeper) on stackie1 for distributed DDL

Use **ClickHouse Keeper** built-in (no separate ZK):
```xml
<keeper_server>
  <tcp_port>9181</tcp_port>
  <server_id>1</server_id>
  <log_storage_path>/var/lib/clickhouse/coordination/log</log_storage_path>
  <snapshot_storage_path>/var/lib/clickhouse/coordination/snapshots</snapshot_storage_path>
  <raft_configuration>
    <server><id>1</id><hostname>stackie1</hostname><port>9234</port></server>
    <server><id>2</id><hostname>stackie2</hostname><port>9234</port></server>
    <server><id>3</id><hostname>stackie3</hostname><port>9234</port></server>
  </raft_configuration>
</keeper_server>
```

Memory limit: `<max_server_memory_usage_to_ram_ratio>0.4</max_server_memory_usage_to_ram_ratio>` (~6 GB cap) to leave headroom for Spark + Doris BE co-tenants.

Start service: `sudo systemctl start clickhouse-server` on all 3 nodes. Verify: `clickhouse-client --query 'SELECT version()'`.

### 3.3 Doris (already installed)

Use existing FE on stackie1:9030, BEs on stackie2/3, `mem_limit = 9G`. Create new DB `tpcds`:
```sql
CREATE DATABASE tpcds;
```
Configure Stream Load endpoint for bulk insert (port 8030).

### 3.4 TPC-DS data generation (dsdgen)

Use official `tpc-ds-tool` from TPC site (or use Databricks's `databricks/spark-sql-perf` fork which bundles dsdgen):

```bash
git clone https://github.com/databricks/tpcds-kit.git /opt/tpcds-kit
cd /opt/tpcds-kit/tools && make OS=LINUX
# binary `dsdgen` produced
```

Generate three scales into `/tmp/tpcds_raw/sf{1,10,100}/`:
```bash
for sf in 1 10 100; do
    mkdir -p /tmp/tpcds_raw/sf$sf
    /opt/tpcds-kit/tools/dsdgen -SCALE $sf -DIR /tmp/tpcds_raw/sf$sf \
        -PARALLEL 8 -CHILD 1 -TERMINATE N
done
```

Output: CSV/DAT files for the 24 TPC-DS tables (`call_center`, `catalog_*`, `customer*`, `date_dim`, `household_demographics`, `income_band`, `inventory`, `item`, `promotion`, `reason`, `ship_mode`, `store*`, `time_dim`, `warehouse`, `web*`, …).

After generation, convert to Parquet (for Iceberg load) using a small PySpark script `prep/csv_to_parquet.py`.

### 3.5 Common results catalog

New Doris DB+table for TPC-DS bench results:

```sql
CREATE DATABASE IF NOT EXISTS tpcds_bench;

CREATE TABLE tpcds_bench.results (
    run_id        VARCHAR(64) NOT NULL,
    engine        VARCHAR(16) NOT NULL,    -- 'spark_iceberg' | 'clickhouse' | 'doris'
    scale_factor  INT         NOT NULL,    -- 1, 10, 100
    query_id      VARCHAR(8)  NOT NULL,    -- 'q1', 'q2', …, 'q39a'
    rep           INT         NOT NULL,    -- 1..N
    cold_warm     VARCHAR(8)  NOT NULL,    -- 'cold' | 'warm'
    ts_start      BIGINT,
    ts_end        BIGINT,
    duration_ms   DOUBLE,
    rows_returned BIGINT,
    bytes_scanned BIGINT,
    cpu_pct_avg   DOUBLE,
    mem_mb_peak   DOUBLE,
    status        VARCHAR(16),             -- 'OK' | 'ERROR' | 'TIMEOUT' | 'SKIPPED'
    error_msg     VARCHAR(2048),
    seed          BIGINT,
    commit_hash   VARCHAR(40),
    notes         VARCHAR(512)
) UNIQUE KEY (run_id, engine, scale_factor, query_id, rep, cold_warm)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES (
    "replication_allocation" = "tag.location.default: 2",
    "light_schema_change"    = "true"
  );
```

---

## 4. Schema definitions per engine

The 24 TPC-DS tables. Build canonical schema in 3 dialects.

| Engine | DDL file | Notes |
|---|---|---|
| Spark + Iceberg | `tpcds/sql/spark_iceberg/schema.sql` | use `CREATE TABLE … USING iceberg LOCATION 's3a://tpcds/iceberg/sf{SF}/<table>'`. Partition large fact tables (`store_sales`, `catalog_sales`, `web_sales`, `inventory`) by `sold_date_sk` or `d_date`. |
| ClickHouse | `tpcds/sql/clickhouse/schema.sql` | use `ENGINE = MergeTree() ORDER BY (…)`. For 3-node distributed, also create `ReplicatedMergeTree` + `Distributed` table per fact. Partition by `toYYYYMM(toDate(d_date))` where applicable. |
| Doris | `tpcds/sql/doris/schema.sql` | use `DUPLICATE KEY` for facts, `UNIQUE KEY` for dimensions. Bucket by primary key, partition large tables by date. |

**Critical decision**: column types must match across engines. Doris `LARGEINT` ≠ ClickHouse `Int128` ≠ Spark `decimal(38,0)`. Use a type mapping table:

| TPC-DS spec | Spark/Iceberg | ClickHouse | Doris |
|---|---|---|---|
| `identifier` (BIGINT) | `bigint` | `Int64` | `bigint` |
| `integer` (INT) | `int` | `Int32` | `int` |
| `decimal(7,2)` | `decimal(7,2)` | `Decimal(7,2)` | `decimal(7,2)` |
| `varchar(N)` | `string` | `String` | `varchar(N)` |
| `char(N)` | `string` | `FixedString(N)` | `char(N)` |
| `date` | `date` | `Date` | `date` |

Doc this table in `tpcds/types.md`.

---

## 5. Query inventory + parity (phase 1, BEFORE smoke test)

### 5.1 Sources to consult

The Sonnet session should fetch query SQL from these upstream repos via `WebFetch`/`WebSearch`. Do **not** invent SQL. Verify the exact path before downloading.

| Source | Search hint |
|---|---|
| **tpcds-pyspark** | The library the user mentioned. Find via `WebSearch: "tpcds-pyspark"`. Contains Spark-dialect queries. |
| **ClickHouse** | `WebSearch: "ClickHouse TPC-DS queries github"`. As of writing, ClickHouse maintains TPC-DS test queries under `tests/queries/` or contrib repos. |
| **Doris** | `WebSearch: "apache doris tpcds tools queries github"`. Doris ships dialect-rewritten TPC-DS queries under `tools/tpcds-tools/queries-sf*/`. |
| **TPC official spec** | `tpc.org` — authoritative templates, but require `dsqgen` to bind parameters. |

Reference query templates (parameter binding done by `dsqgen` or hand-coded values from upstream forks): treat the bound-parameter versions as canonical; do NOT re-bind. Pick the parameter set used by Spark TPC-DS reference (typical: stream 0).

### 5.2 Query name normalisation

Use lower-case `q<N>` filenames. Suffix handling:

- `q1.sql`, `q2.sql`, …, `q99.sql` for unambiguous queries.
- `q14a.sql`, `q23a.sql`, `q24a.sql`, `q39a.sql`, `q77a.sql`, `q90a.sql` (or wherever the spec has variants) — keep ONLY the `a` variant. Drop `b`. If a source only has the `b` variant, rewrite to match `a` semantics.

Final target: **~95 queries** in each engine's `queries/` directory after normalisation.

### 5.3 Parity audit (semi-automated)

Build `tpcds/parity_audit.py`:

1. For each `q<N>`, load the three engine variants.
2. Normalise whitespace + case.
3. Tokenise. Check token-by-token for "semantic shape" — same `SELECT`, same `FROM` tables, same `GROUP BY`/`HAVING` columns. Differences in date function names (`date_add` vs `addDays`) are OK; differences in projection columns are NOT.
4. Emit `tpcds/parity_report.md` flagging any non-trivial divergence.

Manual review of parity_report.md before smoke test.

### 5.4 Known-incompatible patterns

Document each and how to handle:

| Pattern | Spark | ClickHouse | Doris | Resolution |
|---|---|---|---|---|
| Window function `RANK() OVER (PARTITION BY ... ORDER BY ...)` | ✓ | ✓ | ✓ | OK across all |
| `ROLLUP` / `CUBE` / `GROUPING SETS` | ✓ | partial | ✓ | rewrite if CH fails |
| Recursive CTEs | ✓ (since 3.5) | ✗ | ✗ | drop query or rewrite |
| `CROSS APPLY` | rewrite to LATERAL | ✗ | rewrite | rewrite to JOIN |
| `INTERVAL '1' YEAR` syntax | ✓ | needs cast | ✓ | use `+ INTERVAL 1 YEAR` consistently |
| Correlated subquery in SELECT clause | ✓ | partial | ✓ | rewrite to JOIN if needed |
| `WITH … (col, col, …)` named CTE columns | ✓ | ✗ | ✓ | drop named cols, use alias |
| `STDDEV_SAMP`, `VAR_SAMP` | ✓ | ✓ | ✓ | OK |
| `FIRST_VALUE` / `LAST_VALUE` ORDER framing | ✓ | differs slightly | ✓ | document |

---

## 6. Smoke tests (MANDATORY — before any timed run)

### 6.1 Goal

Confirm each of the ~95 queries runs to completion on each of the 3 engines at **SF=1**. Output: a 95×3 parity matrix marking OK / ERROR / TIMEOUT / SKIPPED.

### 6.2 Procedure

1. Generate SF=1 dataset (one-time, ~5 min).
2. Load into each engine (one-time, ~10 min × 3 engines = 30 min).
3. Run each query once on each engine with a 5-minute timeout.
4. Record status + error message in `tpcds_bench.results` with `run_id='smoke_001'`, `rep=0`, `cold_warm='smoke'`.
5. Generate parity matrix HTML/Markdown.

### 6.3 Pass criteria

- ≥ **80 queries** OK on each engine (out of ~95).
- Every query that is OK on at least 2 engines must be addressed for the third — either rewritten to work or explicitly dropped.
- **Final query set** = the intersection of OK queries across all three engines. Expect 70–90 queries in the final set.

### 6.4 Smoke runner

`tpcds/smoke.py`:

```python
# pseudo-code
for engine in ('spark_iceberg', 'clickhouse', 'doris'):
    for q in queries:
        sql = read_query(engine, q)
        t0 = time.time()
        try:
            result = run_with_timeout(engine, sql, timeout_s=300)
            status = 'OK'
            rows = len(result)
        except TimeoutError:
            status = 'TIMEOUT'; rows = -1
        except Exception as e:
            status = 'ERROR'; err = str(e)[:1000]; rows = -1
        record_result('smoke_001', engine, sf=1, q, rep=0, 'smoke', t0, time.time(),
                      status, rows, err)
emit_parity_matrix()
```

### 6.5 Result correctness check (sanity)

For queries that succeed on all 3 engines, compare returned row count + sum of one numeric column. Mismatch ≥ 0.1% → flag. Often caused by:
- Different ORDER BY tie-breaking (acceptable if row sets equal)
- Different rounding in DECIMAL math (document)
- Actual semantic difference (drop or rewrite)

Result audit table: `tpcds_bench.smoke_correctness (run_id, query_id, engine, rows, num_checksum, status)`.

---

## 7. Full benchmark methodology

### 7.1 Per-query protocol (all engines)

For each `(engine, scale, query)` cell:

1. Cold cache: drop OS page cache + engine internal cache.
   - Spark: `spark.catalog.clearCache()` + `echo 3 > /proc/sys/vm/drop_caches` on all nodes.
   - ClickHouse: `SYSTEM DROP MARK CACHE`, `SYSTEM DROP UNCOMPRESSED CACHE`, restart server (slow but most reliable). Use `SYSTEM DROP CACHE` if version ≥ 23.
   - Doris: `ADMIN SET FRONTEND CONFIG ("query_cache_size" = "0");` between runs.
2. Run query, record duration (cold).
3. Run 4 more times to amortise JIT/cache, record durations (warm 1–4).
4. Aggregate: cold_ms (1 value), warm_ms (mean of warm runs, std).
5. Insert 5 rows into `tpcds_bench.results` (1 cold + 4 warm).

Timeout per query: 1800 s (30 min) at SF=100. Below: 600 s at SF=10, 300 s at SF=1.

### 7.2 Workload + sweep matrix

Final sweep:

| Variable | Values |
|---|---|
| engine | spark_iceberg, clickhouse, doris |
| scale_factor | 1, 10, 100 |
| query_id | (set of ~80 surviving queries) |
| rep | 5 per query (1 cold + 4 warm) |

Total: 3 × 3 × 80 × 5 = **3,600 individual query executions**.

Time estimate:
- SF=1: avg 2 s/query → 80 × 5 × 3 engines = 2000 s ≈ 35 min
- SF=10: avg 20 s/query → 80 × 5 × 3 = 24000 s ≈ 7 hours
- SF=100: avg 200 s/query → 80 × 5 × 3 = 240000 s ≈ 67 hours

**SF=100 is the long pole.** Schedule it as a weekend-long run with monitoring.

### 7.3 Resource isolation during runs

Co-tenants on cluster (Kafka, streaming jobs, etc.) MUST be quiesced during TPC-DS bench. Document in pre-flight:

```bash
# Pre-bench: stop streaming services
sudo systemctl stop kafka                   # all 3 nodes — ONLY if streaming not needed
# OR pause via consumer lag drain
# Spark / Flink: kill any running streaming jobs
# Doris BE: keep — needed for TPC-DS itself
```

If streaming MUST stay running (it's the thesis's main subject), declare in §Threats to Validity and run TPC-DS overnight when streaming load is low.

### 7.4 Engine-specific tuning (limit to 1 documented config per engine)

| Engine | Default | Tuned |
|---|---|---|
| Spark+Iceberg | `executor.cores=2, executor.memory=4g, shuffle.partitions=200` | `executor.cores=4, executor.memory=8g, shuffle.partitions=24` |
| ClickHouse | default | `max_threads=8, max_memory_usage=8000000000` |
| Doris | `mem_limit=9G` (already set) | `parallel_fragment_exec_instance_num=8` per session |

Run both default + tuned variants at SF=10; pick the better and use it for SF=1 and SF=100.

### 7.5 Metrics collection

- **duration_ms**: wall-clock from query submission to first row returned (or to completion if `LIMIT` not set). Use engine's own timing where available.
- **rows_returned**: row count of result set.
- **bytes_scanned**: `EXPLAIN ANALYZE` output (best effort per engine).
- **cpu_pct_avg**: `mpstat 1 N | tail -1` sampling, averaged.
- **mem_mb_peak**: per-engine process RSS sample every 5 s, take max.
- **timeout / error**: status + message.

### 7.6 Per-cell repetitions

5 reps per cell (1 cold + 4 warm). Mean ± std reported. Drop the cold time if warm reps are the operationally-meaningful number (most analytics workloads run warm).

---

## 8. Cluster bring-up sequence (one-time)

```
A. Install Iceberg jar on Spark (3 nodes)             — 5 min
B. Install ClickHouse + Keeper on stackie1/2/3        — 30 min
   B1. apt install
   B2. /etc/clickhouse-server/config.d/cluster.xml
   B3. ClickHouse Keeper started
   B4. clickhouse-client smoke: SELECT 1
C. Verify Doris.tpcds DB created                       — 5 min
D. Install tpcds-kit + generate SF=1 data              — 10 min
E. Build CSV→Parquet converter                         — 30 min build, ~5 min/SF1
F. Per-engine loader scripts (§9)                      — 1 day build, ~10 min/SF1 to load
G. Create tpcds_bench.results table on Doris           — 5 min
H. Smoke test (§6)                                     — 1 hour
I. Parity audit + query fixes                          — half day
J. Re-run smoke after fixes                            — 1 hour
K. Full SF=1 benchmark                                 — 1 hour
L. Full SF=10 benchmark                                — 8 hours
M. Full SF=100 benchmark                               — 3 days
```

Total: ~5–7 days end-to-end calendar time. Active hours: ~2 days build + monitoring time.

---

## 9. Files to build

```
tpcds/
├── plans/
│   └── (this file, copied here for reference)
├── ddl/
│   ├── spark_iceberg/schema.sql       # CREATE TABLE … USING iceberg
│   ├── clickhouse/schema.sql          # CREATE TABLE … ENGINE = MergeTree …
│   ├── doris/schema.sql               # CREATE TABLE … DISTRIBUTED BY HASH(...)
│   ├── clickhouse/distributed.sql     # Distributed and ReplicatedMergeTree wrappers
│   └── types.md                       # column type mapping table
├── queries/
│   ├── spark_iceberg/q1.sql … q99.sql    # ~95 files post-normalise
│   ├── clickhouse/q1.sql …
│   ├── doris/q1.sql …
│   └── parity_report.md
├── prep/
│   ├── csv_to_parquet.py              # PySpark conversion, used for Iceberg
│   ├── load_spark_iceberg.py          # Spark → Iceberg load
│   ├── load_clickhouse.py             # CSV → ClickHouse via INSERT or clickhouse-client --query
│   └── load_doris.py                  # Stream Load (HTTP 8030)
├── bench/
│   ├── parity_audit.py                # §5.3
│   ├── smoke.py                       # §6.4
│   ├── run_full.py                    # §7 — main runner
│   ├── drop_caches.sh                 # §7.1 cold-cache helper, runs over ssh
│   ├── load_results.py                # writes to tpcds_bench.results via Doris Stream Load
│   └── monitor.py                     # samples cpu/mem during a run
├── viz/
│   ├── viz_parity_matrix.py           # heat-map of OK/ERR/TIMEOUT per (query, engine)
│   ├── viz_query_times.py             # bar chart per scale + engine grouped by query
│   ├── viz_scalability.py             # log-log throughput vs SF, line per engine
│   └── viz_geomean.py                 # geomean speedup per engine, headline figure
└── results/
    ├── smoke_001/parity_matrix.csv
    └── full_001/{run_logs, per_query_csv}
```

---

## 10. Reporting figures + tables

For the thesis evaluation chapter (new subsection or new chapter — TBD per `THESIS_MASTER_PLAN.md`):

| Fig | Title | Axes |
|---|---|---|
| TC-fig-1 | Parity matrix | heatmap, queries (y) × engines (x) × status colour. Headline: how many queries each engine handles. |
| TC-fig-2 | Cold vs warm distribution | violin per engine. Shows JIT / cache amortisation. |
| TC-fig-3 | Geo-mean query time per engine per SF | grouped bars, 3 SF × 3 engines. Headline single number. |
| TC-fig-4 | Per-query time at SF=10 | stacked bars (engine), queries sorted by Doris time. Highlights wins / losses. |
| TC-fig-5 | Scalability (log-log) | x = SF, y = geomean time; line per engine + slope label. Headline scalability claim. |
| TC-fig-6 | Storage footprint | bars, SF × engine, GB on disk. |
| TC-fig-7 | Cold cache miss penalty | (cold − warm) / warm ratio per engine. |

Tables:
- T1: Parity audit summary (queries OK / dropped / rewritten per engine)
- T2: Geomean + p50/p95 query time per (engine, SF)
- T3: Top-5 best / worst queries per engine
- T4: Operational metrics (load time, storage size, install LOC)

---

## 11. Per-engine specifics (cheat sheet)

### 11.1 Spark + Iceberg

- Submit via `spark-submit --master spark://stackie1:7077`.
- Set `spark.sql.catalog.iceberg.warehouse` to the RustFS bucket.
- Use `iceberg.<table>` qualified names in queries.
- For SF=100, pre-rewrite manifests with `CALL iceberg.system.rewrite_manifests('<table>')` to consolidate.
- Use `spark.sql.parquet.compression.codec=zstd`.

### 11.2 ClickHouse

- Use `clickhouse-client --multiquery --time -q "..."` to capture query time.
- For distributed: query the `Distributed` table; CH automatically fans out to local replicas via `ReplicatedMergeTree`.
- Cold-cache: `SYSTEM DROP MARK CACHE`, `SYSTEM DROP UNCOMPRESSED CACHE`. On version ≥ 23, also `SYSTEM DROP FILESYSTEM CACHE`.
- Increase `max_threads=8` to match Spark/Doris parallelism. Doc both default + tuned.

### 11.3 Doris

- Submit via `mysql -h stackie1 -P 9030 -u root -p"Stackie@DATN253"` with `-e "<sql>"`.
- Stream Load for bulk insert; batch size 5000–50000 rows (per `INFRA_BENCHMARK_PLAN.md` §5).
- Set `parallel_fragment_exec_instance_num` in session for fair comparison.
- Use `EXPLAIN` for bytes_scanned estimation.

---

## 12. Risks + mitigations

| Risk | Likelihood | Impact | Mitigation |
|---|---|---|---|
| Disk full at SF=100 | M | bench aborted | Pre-check free space (need ≥ 700 GB after SF=10 keep). Drop SF=10 data before SF=100 run if needed. |
| ClickHouse install fails on cluster (repo blocked) | L | new install path needed | Have manual `.deb` download fallback ready. |
| TPC-DS query incompatible on a single engine | H | manual rewrite or drop | Plan up to 1 day for rewriting. Document each. |
| Query timeout at SF=100 (>30 min) | M | row recorded as TIMEOUT | Acceptable; report % timeouts per engine. |
| Engine memory OOM at SF=100 | M | engine crashes mid-run | Doris BE `mem_limit=9G` already constrained; ClickHouse `max_memory_usage` should match. |
| Co-tenant streaming contention | H | noisy timing | Run TPC-DS overnight or quiesce streaming via `systemctl stop kafka` temporarily. |
| Disk I/O contention with RustFS for Iceberg vs local for CH/Doris | M | unfair comparison | Document storage substrate per engine; do NOT claim it as engine-only result. |
| Cold-cache reset incomplete | M | warm times leak into "cold" | Test cold-cache helper; verify with iostat. |
| Doris compaction backlog during SF=100 load | M | slow first SF=100 query | Wait for compaction to drain (`SHOW PROC '/compactions'`) before timing. |

---

## 13. Out of scope

- Comparing to Snowflake / BigQuery / Trino / Athena
- TPC-DS power@size formal score
- Concurrency tests (multi-query simultaneous)
- Network failure / split-brain tests (covered for streaming in INFRA_PLAN)
- Encryption at rest / TLS measurements
- Pricing $/query comparison (no cloud equivalent here)

---

## 14. Anti-goals (don't get distracted)

- Implementing custom query optimizer rules
- Tuning per-query plans (only system-level config)
- TPC-H comparison (different spec, different goal)
- Writing a TPC-DS data generator from scratch (use upstream `dsdgen`)
- Productionizing the lakehouse around Iceberg (separate work)
- Comparing different file formats (ORC, Avro) — stick to Parquet for Iceberg, native for CH and Doris

---

## 15. Open decisions (block list)

**All resolved 2026-06-01.**

| ID | Question | Resolution |
|---|---|---|
| A1 | ClickHouse topology | **3-shard distributed** across stackie1/2/3 via ClickHouse Keeper. |
| A2 | Iceberg catalog | **Hadoop file catalog** (simplest, points to RustFS S3 warehouse). |
| A3 | Max scale factor | **SF=100** confirmed final ceiling (no SF=300 attempt). |
| A4 | Iceberg storage substrate | **RustFS S3** (`s3a://tpcds/iceberg`). Matches lakehouse story. |
| A5 | Tuning selection | Pick best on **SF=10**, reuse for SF=1 + SF=100. |
| A6 | Disk management for SF=100 | **Keep SF=10 if possible**, drop only if disk forces it. |

---

## 16. Execution roadmap (phases)

Each phase has goal, prereqs, exit criteria, checkpoint.

### Phase T0 — Plan review + decisions

- User reviews this file, answers A1–A6.
- Confirm cluster is solo + windowed for ~5-day campaign.
- Exit: A1–A6 resolved; phase T1 unblocked.

### Phase T1 — Cluster bring-up

- Install Iceberg jar on Spark cluster.
- Install ClickHouse + Keeper on 3 nodes.
- Create Doris `tpcds` DB.
- Install tpcds-kit; verify dsdgen builds.
- Create `tpcds_bench.results` Doris table.
- Exit: smoke `SELECT 1` works on all 3 engines; dsdgen produces a tiny test file.
- Checkpoint: `SESSION_<date>_tpcds_phase_t1.md`.

### Phase T2 — Query inventory + parity

- Fetch SQL from 3 upstream sources.
- Normalise filenames (q<N>, drop `b` suffixes).
- Build canonical query set per engine.
- Run `tpcds/bench/parity_audit.py` → emit parity_report.md.
- Manual fix obvious divergences.
- Exit: 95 files per engine, parity_report.md accepted.
- Checkpoint: `SESSION_<date>_tpcds_phase_t2.md`.

### Phase T3 — SF=1 data + smoke

- Generate SF=1 data via dsdgen.
- Convert CSV → Parquet.
- Load into all 3 engines.
- Run `smoke.py` → parity matrix.
- Identify failing queries; rewrite or drop.
- Re-run smoke until ≥ 80 queries OK on each engine.
- Verify result correctness (row count + checksum) for cross-engine agreement.
- Exit: final query set defined (= intersection of OK across 3 engines).
- Checkpoint: `SESSION_<date>_tpcds_phase_t3.md`.

### Phase T4 — Full SF=1 benchmark

- Run all 80+ queries × 3 engines × 5 reps at SF=1.
- Write to `tpcds_bench.results` with `run_id='full_sf1_001'`.
- Wall time: ~1 hour.
- Exit: complete dataset for SF=1.
- Checkpoint: `SESSION_<date>_tpcds_phase_t4.md`.

### Phase T5 — Full SF=10 benchmark + tuning experiment

- Generate SF=10 data + load.
- Run default + tuned configs to choose winner.
- Run full benchmark with chosen config.
- Wall time: ~8 hours (overnight).
- Exit: SF=10 dataset complete; tuned config chosen.
- Checkpoint: `SESSION_<date>_tpcds_phase_t5.md`.

### Phase T6 — Full SF=100 benchmark

- Generate SF=100 data (~5 hours).
- Load (~3 hours per engine).
- Run benchmark with chosen tuned config.
- Wall time: ~2–3 days; watch for timeouts.
- Exit: SF=100 dataset complete.
- Checkpoint: `SESSION_<date>_tpcds_phase_t6.md`.

### Phase T7 — Reporting + figures

- Build all 7 figures via `tpcds/viz/*.py`.
- Build all tables.
- Write thesis-chapter prose.
- Exit: PDFs in `thesis_report/graphics/TPCDS/`, prose in new chapter.
- Checkpoint: `SESSION_<date>_tpcds_phase_t7.md`.

---

## 17. Concrete next-session prompt (for Sonnet)

> Begin TPC-DS benchmark setup per `TPCDS_BENCHMARK_PLAN.md`. All §15 blockers A1–A6 closed (see §15 for resolutions: CH 3-shard, Iceberg Hadoop catalog on RustFS, SF=100 max, SF=10 tune-pick reused, keep SF=10 if disk allows). Begin Phase T1 (Cluster bring-up): install Iceberg jar on Spark (3 nodes), install ClickHouse + Keeper on stackie1/2/3 with 3-shard cluster config, create Doris `tpcds` DB + `tpcds_bench.results` table, install `tpcds-kit` + verify `dsdgen` builds. Confirm each cluster mutation in chat before running. Write checkpoint `SESSION_<date>_tpcds_phase_t1.md` after each install step. Stop before Phase T2 if any install fails.

Then for subsequent sessions:

> Continue TPC-DS work per `TPCDS_BENCHMARK_PLAN.md`. Read latest 3 checkpoints in `checkpoints/INDEX.md`. Identify current phase; execute next phase. Smoke tests in §6 are mandatory before any timed full run. Always honour the per-run protocol in §7.1 (cold-cache reset, 5 reps, write to `tpcds_bench.results`).

---

## 18. References (for thesis bibliography)

These should be added to `thesis_report/refs/thesis.bib`:

- TPC. 2021. *TPC Benchmark DS — Standard Specification, v3.2.0*. tpc.org.
- Boncz, P. *et al.* 2013. *TPC-H Analyzed* — note adjacent benchmark, for context.
- Pavlo, A. *et al.* 2009. *A Comparison of Approaches to Large-Scale Data Analysis* (SIGMOD). Historical context.
- Armbrust, M. *et al.* 2021. *Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores* (VLDB). For lakehouse framing.
- ClickHouse, Inc. 2024. *ClickHouse documentation — Benchmarks*. clickhouse.com.
- Apache Doris docs — Storage / Query Engine sections.

---

## 19. Version log

| Date | Author | Change |
|---|---|---|
| 2026-06-01 | Claude (caveman) + user | initial draft |
| 2026-06-01 | Claude + user | A1–A6 all closed (see §15). T1 unblocked. |
