-- Local-demo sink schema: MySQL/MariaDB stand-in for the Doris `ufms` live tables
-- (see doris/create_tables.sql for the cluster originals). Applied by
-- `cluster/local_demo.sh setup`.
--
-- Two deliberate differences from the Doris DDL:
--   * no primary/unique key. Doris' UNIQUE KEY (ts, cell_id) upserts on conflict;
--     a plain JDBC append would instead raise a duplicate-key error and kill the
--     stream. Every batch stamps a distinct wall-clock `ts`, so no dedup is needed.
--   * no dynamic partitioning. Retention is the prune loop in local_demo.sh
--     (DELETE older than $RETENTION_MIN minutes) instead of 3-day day-partitions.

CREATE DATABASE IF NOT EXISTS ufms
    DEFAULT CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS ufms.live_cells (
    ts          DATETIME     NOT NULL,   -- driver wall-clock at batch emit
    cell_id     VARCHAR(24)  NOT NULL,   -- h3 cell string at resolution 8
    lat         DOUBLE,                  -- centroid of the batch's points in the cell
    lon         DOUBLE,
    cnt         BIGINT,                  -- events in this cell this batch
    n_vehicles  INT,
    avg_speed   DOUBLE,
    KEY idx_ts (ts)                      -- the dashboard's window filter
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS ufms.live_metrics (
    ts               DATETIME    NOT NULL,
    events           BIGINT,               -- events in this batch
    active_vehicles  INT,
    avg_speed        DOUBLE,
    ingest_lag_ms    DOUBLE,               -- now - producer emit_t
    top_cell         VARCHAR(24),
    top_lat          DOUBLE,
    top_lon          DOUBLE,
    top_cnt          BIGINT,
    KEY idx_ts (ts)
) ENGINE=InnoDB;
