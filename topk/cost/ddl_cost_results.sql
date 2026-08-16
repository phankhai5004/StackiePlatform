-- DDL for ufms.cost_results
-- See COST_ANALYSIS_PLAN.md §6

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
