-- DDL for the top-K H3 busy-cell axis (sink + results tables).
-- Extracted from doris/create_tables.sql + cost/ddl_cost_results.sql in the parent
-- repo; that file is the authoritative source and also carries the anomaly,
-- platform-benchmark and TPC-DS tables, which this axis does not use.
--
--   mysql -h <FE> -P 9030 -u root -p < doris/topk_tables.sql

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

-- Per-run cost-model figures (cost/compute_costs.py). Copied from
-- cost/ddl_cost_results.sql, which is also in this tree.
CREATE TABLE IF NOT EXISTS ufms.cost_results (
    run_id            VARCHAR(50)  NOT NULL,
    source_table      VARCHAR(32)  NOT NULL,
    engine            VARCHAR(20),
    algo              VARCHAR(16),
    epsilon           DOUBLE,
    test_id           VARCHAR(16),
    runtime_s         DOUBLE,
    vcpu_hr           DOUBLE,
    memory_gb_hr      DOUBLE,
    egress_gb         DOUBLE,
    disk_io_gb        DOUBLE,
    records_in        BIGINT,
    cost_compute_usd  DOUBLE,
    cost_egress_usd   DOUBLE,
    cost_io_usd       DOUBLE,
    cost_total_usd    DOUBLE,
    cost_per_1m_usd   DOUBLE,
    pricing_profile   VARCHAR(16),
    pricing_date      DATE,
    notes             VARCHAR(256)
)
ENGINE=OLAP
DUPLICATE KEY(run_id, source_table)
DISTRIBUTED BY HASH(run_id) BUCKETS 4
PROPERTIES("replication_num"="1");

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
