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
