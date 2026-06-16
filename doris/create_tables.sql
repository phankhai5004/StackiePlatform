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
