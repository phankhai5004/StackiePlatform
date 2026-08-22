-- DDL for idea6 top-K streaming pipeline sink tables.
-- Run once against stackie1:9030 as root.

CREATE DATABASE IF NOT EXISTS ufms;

-- Streaming engine output: top-K cells per window per run
CREATE TABLE IF NOT EXISTS ufms.topk_cells (
    window_end  DATETIME     NOT NULL,
    engine      VARCHAR(16)  NOT NULL,   -- 'spark' | 'flink' | 'python'
    algo        VARCHAR(16)  NOT NULL,   -- 'exact' | 'ss' | 'mg' | 'cms' | 'lc'
    run_id      VARCHAR(32)  NOT NULL,
    rank        INT          NOT NULL,
    cell_id     VARCHAR(24)  NOT NULL,   -- h3 cell string at resolution 8
    approx_cnt  BIGINT       NOT NULL,
    emit_t      DATETIME     NOT NULL,   -- engine wall-clock at emission
    sink_t      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (window_end, engine, algo, run_id, rank)
  DISTRIBUTED BY HASH(run_id) BUCKETS 12
  PROPERTIES ("replication_num" = "2");

-- Oracle: exact top-K from offline Doris GROUP BY (ground truth)
CREATE TABLE IF NOT EXISTS ufms.topk_oracle (
    window_end  DATETIME    NOT NULL,
    slice       VARCHAR(16) NOT NULL,   -- 'small' | 'medium' | 'large'
    rank        INT         NOT NULL,
    cell_id     VARCHAR(24) NOT NULL,
    exact_cnt   BIGINT      NOT NULL
) UNIQUE KEY (window_end, slice, rank)
  DISTRIBUTED BY HASH(window_end) BUCKETS 12
  PROPERTIES ("replication_num" = "2");

-- ── Online speed-anomaly axis (extends the heavy-hitter top-K) ──────────────

-- Streaming detector output: one row per (window, busy cell) per run.
CREATE TABLE IF NOT EXISTS ufms.cell_anomalies (
    window_end  DATETIME     NOT NULL,
    engine      VARCHAR(16)  NOT NULL,   -- 'spark' | 'flink' | 'python'
    detector    VARCHAR(16)  NOT NULL,   -- 'ewma_z' | 'welford_z' | 'hst' | 'pagehinkley'
    run_id      VARCHAR(64)  NOT NULL,
    cell_id     VARCHAR(24)  NOT NULL,   -- h3 cell string at resolution 8
    mean_speed  DOUBLE       NOT NULL,   -- window mean speed for the cell (km/h)
    score       DOUBLE       NOT NULL,   -- detector anomaly score
    is_anomaly  BOOLEAN      NOT NULL,   -- thresholded flag
    emit_t      DATETIME     NOT NULL,   -- engine wall-clock at emission
    latency_ms  DOUBLE,                  -- sink wall-clock - latest producer ingest_t
    sink_t      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (window_end, engine, detector, run_id, cell_id)
  DISTRIBUTED BY HASH(run_id) BUCKETS 12
  PROPERTIES ("replication_num" = "2");

-- Oracle: offline ground-truth anomaly labels per (window, busy cell).
-- A cell-window is labelled anomalous when its mean speed deviates beyond a
-- robust z (median + MAD over all of that cell's window means in the slice).
CREATE TABLE IF NOT EXISTS ufms.speed_anomaly_oracle (
    window_end  DATETIME    NOT NULL,
    slice       VARCHAR(16) NOT NULL,
    cell_id     VARCHAR(24) NOT NULL,
    mean_speed  DOUBLE      NOT NULL,
    robust_z    DOUBLE      NOT NULL,
    label       BOOLEAN     NOT NULL    -- 1 = true anomaly (congestion or incident)
) UNIQUE KEY (window_end, slice, cell_id)
  DISTRIBUTED BY HASH(window_end) BUCKETS 12
  PROPERTIES ("replication_num" = "2");

-- Per-run aggregate detection-quality + systems metrics for the anomaly axis.
CREATE TABLE IF NOT EXISTS ufms.anomaly_results (
    run_id         VARCHAR(64)  NOT NULL,
    engine         VARCHAR(16)  NOT NULL,
    detector       VARCHAR(16)  NOT NULL,
    threshold      DOUBLE,
    slice          VARCHAR(16)  NOT NULL,
    rate_rps       INT,
    parallelism    INT,
    precision_val  DOUBLE,
    recall_val     DOUBLE,
    f1             DOUBLE,
    roc_auc        DOUBLE,
    n_pred         BIGINT,       -- predicted anomalies
    n_true         BIGINT,       -- oracle anomalies
    n_cells        BIGINT,       -- scored (window, cell) pairs
    e2e_p50_ms     DOUBLE,
    e2e_p95_ms     DOUBLE,
    e2e_p99_ms     DOUBLE,
    throughput_rps DOUBLE,
    cpu_pct_avg    DOUBLE,
    rss_mb_avg     DOUBLE,
    rss_mb_max     DOUBLE,
    ts             DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (run_id)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES ("replication_num" = "2");

-- ── Lambda platform benchmark: speed + batch layers + serving view ─────────────
-- Per-cell windowed aggregate. The SPEED layer is written by the streaming sink
-- (engines/spark/lakehouse_sink.py --sink doris, via spark-doris-connector); the
-- BATCH layer is recomputed from the RustFS master dataset by
-- engines/spark/batch_recompute.py. Both share one schema so the serving view
-- can UNION them.

CREATE TABLE IF NOT EXISTS ufms.platform_cells_speed (
    window_end  DATETIME     NOT NULL,
    cell_id     VARCHAR(24)  NOT NULL,   -- h3 res-8 cell string
    cnt         BIGINT       NOT NULL,
    n_vehicles  INT          NOT NULL,
    avg_speed   DOUBLE       NOT NULL,
    emit_t      DATETIME,                -- engine wall-clock at emission (freshness)
    sink_t      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (window_end, cell_id)
  DISTRIBUTED BY HASH(cell_id) BUCKETS 12
  PROPERTIES ("replication_num" = "2", "enable_unique_key_merge_on_write" = "true");

CREATE TABLE IF NOT EXISTS ufms.platform_cells_batch (
    window_end  DATETIME     NOT NULL,
    cell_id     VARCHAR(24)  NOT NULL,
    cnt         BIGINT       NOT NULL,
    n_vehicles  INT          NOT NULL,
    avg_speed   DOUBLE       NOT NULL,
    emit_t      DATETIME,                -- batch recompute wall-clock
    sink_t      DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (window_end, cell_id)
  DISTRIBUTED BY HASH(cell_id) BUCKETS 12
  PROPERTIES ("replication_num" = "2", "enable_unique_key_merge_on_write" = "true");

-- Serving layer: batch is authoritative; the speed layer fills only the windows
-- newer than the latest window the batch run has recomputed (cutoff = MAX batch
-- window_end). Parameter-free, so it is a plain view.
CREATE VIEW IF NOT EXISTS ufms.platform_cells AS
SELECT window_end, cell_id, cnt, n_vehicles, avg_speed, 'batch' AS layer
  FROM ufms.platform_cells_batch
UNION ALL
SELECT window_end, cell_id, cnt, n_vehicles, avg_speed, 'speed' AS layer
  FROM ufms.platform_cells_speed
 WHERE window_end > (SELECT COALESCE(MAX(window_end), '1970-01-01 00:00:00')
                       FROM ufms.platform_cells_batch);

-- Per-run aggregate benchmark results
CREATE TABLE IF NOT EXISTS ufms.bench_results (
    run_id         VARCHAR(32)  NOT NULL,
    engine         VARCHAR(16)  NOT NULL,
    algo           VARCHAR(16)  NOT NULL,
    epsilon        DOUBLE       NOT NULL,
    k              INT          NOT NULL,
    window_s       INT          NOT NULL,
    slide_s        INT          NOT NULL,
    rate_rps       INT          NOT NULL,
    parallelism    INT          NOT NULL,
    slice          VARCHAR(16)  NOT NULL,
    precision_at_k DOUBLE,
    recall_at_k    DOUBLE,
    are            DOUBLE,       -- average relative error
    kendall_tau    DOUBLE,
    p50_latency_ms BIGINT,
    p95_latency_ms BIGINT,
    p99_latency_ms BIGINT,
    throughput_rps BIGINT,
    mem_mb         DOUBLE,
    ts             DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (run_id)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES ("replication_num" = "2");

-- ── Lambda-vs-Lakehouse platform benchmark results ─────────────────────────────
-- One row per run (per rep), written by bench/load_platform_results.py from the
-- per-run CSVs that bench/run_platform.sh + run_platform_fault.sh produce. The four
-- metric axes of docs/platform_benchmark_plan.md share this table; a given run fills
-- only the columns its axis measures (the rest stay NULL). Aggregation to mean +/- sd
-- per cell happens in bench/viz_platform.py (same pattern as bench_results/viz_thesis),
-- so no mean/sd columns are stored here. Dedicated table (sibling of the older
-- infra_bench_results, which holds the Kafka/Spark K/SS infra rows) so the platform
-- campaign stays isolated.
CREATE TABLE IF NOT EXISTS ufms.platform_results (
    run_id           VARCHAR(96)  NOT NULL,
    arch             VARCHAR(16)  NOT NULL,   -- 'lambda' (doris) | 'lakehouse' (iceberg)
    sink             VARCHAR(16)  NOT NULL,   -- 'doris' | 'iceberg'
    engine           VARCHAR(16)  NOT NULL,   -- 'spark' | 'flink'
    codec            VARCHAR(8),              -- 'zstd' | 'lz4'
    rate_rps         INT,                     -- producer input rate (axis 1)
    fault            VARCHAR(24),             -- 'none'|'worker-kill'|'tm-kill'|'broker-kill'|'netem' (axis 4a)
    schema_mode      VARCHAR(24),             -- 'static' | 'add-col' (axis 4b)
    slice            VARCHAR(16),             -- 'small'|'medium'|'large'
    dataset          VARCHAR(32),             -- 'raw'|'aggregated' or grid cell (dense_1m,sparse_10m,...)
    reps             INT,                     -- reps this run summarises (1 for a single rep)
    -- axis 1: ingest throughput + freshness
    write_rps        DOUBLE,                  -- sink committed rows/s over steady state
    lag_records      BIGINT,                  -- mean consumer lag
    peak_lag_records BIGINT,                  -- max consumer lag
    freshness_p50_ms DOUBLE,
    freshness_p95_ms DOUBLE,
    freshness_p99_ms DOUBLE,
    -- axis 2: query latency
    query_id         VARCHAR(8),              -- 'Q1'|'Q2'|'Q3' (NULL = run-level row)
    query_p50_ms     DOUBLE,
    query_p95_ms     DOUBLE,
    query_p99_ms     DOUBLE,
    query_mean_ms    DOUBLE,
    query_delta_uw_ms DOUBLE,                 -- under-write minus cold
    -- axis 3: storage footprint (raw = as streaming left it; *_maintained = after
    -- Iceberg compact + rewrite_manifests + expire_snapshots; Doris maintained==raw)
    rows_ingested    BIGINT,
    footprint_gib    DOUBLE,
    compression_ratio DOUBLE,
    bytes_per_row    DOUBLE,
    meta_overhead_pct DOUBLE,
    snapshots        INT,
    footprint_gib_maintained      DOUBLE,
    compression_ratio_maintained  DOUBLE,
    meta_overhead_pct_maintained  DOUBLE,
    snapshots_maintained          INT,
    -- axis 4: resilience + schema evolution
    recovery_s       DOUBLE,
    tput_drop_pct    DOUBLE,
    max_latency_spike_ms DOUBLE,
    max_freshness_spike_ms DOUBLE,    -- max newest-commit visibility age minus steady baseline
    commit_stall_s   DOUBLE,          -- longest post-fault gap between commits
    passes           INT,             -- bounded producer passes (raw correctness run)
    expected         BIGINT,          -- passes * rows_per_pass (bbox-filtered)
    committed_delta  BIGINT,          -- committed rows attributable to the run
    missing_rows     BIGINT,          -- max(0, expected - committed_delta)
    duplicate_rows   BIGINT,          -- max(0, committed_delta - expected)
    exactly_once     BOOLEAN,         -- committed_delta == expected
    net_delay_ms     INT,                     -- injected netem delay for this row
    net_loss_pct     DOUBLE,
    net_p50_ms       DOUBLE,
    net_p95_ms       DOUBLE,
    net_p99_ms       DOUBLE,
    schema_change_ms DOUBLE,
    reader_downtime_s DOUBLE,
    old_snapshot_readable BOOLEAN,
    -- provenance
    seed             INT,
    commit_hash      VARCHAR(40),
    notes            VARCHAR(512),
    ts               DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (run_id)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES ("replication_num" = "2");

-- ── TPC-DS serving-query benchmark results (Doris warehouse vs Iceberg lakehouse) ──
-- One row per (run, engine, scale factor, query, rep), written by
-- tpcds/bench/load_tpcds_results.py from the per-engine CSVs that tpcds/bench/smoke.py
-- produces. Per-rep rows; tpcds/viz/viz_tpcds.py aggregates mean +/- sd per query.
-- Dedicated table (TPC-DS is its own axis, separate from the streaming platform_results).
CREATE TABLE IF NOT EXISTS ufms.tpcds_results (
    run_id     VARCHAR(64)  NOT NULL,
    engine     VARCHAR(16)  NOT NULL,   -- 'doris' | 'spark_iceberg' | 'clickhouse'
    sf         INT          NOT NULL,   -- scale factor (1 smoke, 10 bench)
    query_id   VARCHAR(8)   NOT NULL,   -- 'q1'..'q99' (+ a/b variants)
    rep        INT          NOT NULL,   -- repetition index (1..n)
    status     VARCHAR(8),              -- 'OK' | 'FAIL' | 'TIMEOUT'
    elapsed_ms BIGINT,                  -- wall time for this query execution
    row_count  BIGINT,                  -- result row count (parity cross-check)
    error      VARCHAR(512),
    commit_hash VARCHAR(40),
    ts         DATETIME     NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (run_id, engine, sf, query_id, rep)
  DISTRIBUTED BY HASH(run_id) BUCKETS 4
  PROPERTIES ("replication_num" = "2");

-- ── Live demo sink tables (engines/spark/live_demo.py -> dashboard/live_app.py) ──
-- Processing-time job: every micro-batch is one live window, so `ts` is wall-clock
-- at the driver, not an event-time window end. Columns must stay in lockstep with
-- the StructTypes in engines/spark/live_demo.py: the spark-doris-connector V2 write
-- requires the DataFrame to carry every column of the table, so no extra columns
-- here (not even a sink_t DEFAULT CURRENT_TIMESTAMP).
--
-- The demo producer loops forever, so both tables are dynamically partitioned by
-- day and keep 3 days. Disk exhaustion is the recurring failure mode on this
-- cluster; an unbounded live table is exactly how it starts.

CREATE TABLE IF NOT EXISTS ufms.live_cells (
    ts          DATETIME     NOT NULL,   -- driver wall-clock at batch emit
    cell_id     VARCHAR(24)  NOT NULL,   -- h3 cell string at resolution 8
    lat         DOUBLE,                  -- centroid of the batch's points in the cell
    lon         DOUBLE,
    cnt         BIGINT,                  -- events in this cell this batch
    n_vehicles  INT,
    avg_speed   DOUBLE
) UNIQUE KEY (ts, cell_id)
  PARTITION BY RANGE (ts) ()
  DISTRIBUTED BY HASH(cell_id) BUCKETS 8
  PROPERTIES (
      "replication_num" = "2",
      "dynamic_partition.enable" = "true",
      "dynamic_partition.time_unit" = "DAY",
      "dynamic_partition.start" = "-3",
      "dynamic_partition.end" = "2",
      "dynamic_partition.prefix" = "p",
      "dynamic_partition.buckets" = "8",
      "dynamic_partition.replication_num" = "2"
  );

-- One summary row per micro-batch (throughput, active vehicles, ingest lag, top cell).
-- ingest_lag_ms stays nullable: live_demo.py writes NULL when the batch carried no
-- producer emit_t to measure against.
CREATE TABLE IF NOT EXISTS ufms.live_metrics (
    ts               DATETIME    NOT NULL,
    events           BIGINT,
    active_vehicles  INT,
    avg_speed        DOUBLE,
    ingest_lag_ms    DOUBLE,             -- now - max(producer emit_t), nullable
    top_cell         VARCHAR(24),
    top_lat          DOUBLE,
    top_lon          DOUBLE,
    top_cnt          BIGINT
) UNIQUE KEY (ts)
  PARTITION BY RANGE (ts) ()
  DISTRIBUTED BY HASH(ts) BUCKETS 2
  PROPERTIES (
      "replication_num" = "2",
      "dynamic_partition.enable" = "true",
      "dynamic_partition.time_unit" = "DAY",
      "dynamic_partition.start" = "-3",
      "dynamic_partition.end" = "2",
      "dynamic_partition.prefix" = "p",
      "dynamic_partition.buckets" = "2",
      "dynamic_partition.replication_num" = "2"
  );
