-- Accuracy metrics: join streaming output vs oracle.
-- Template variables: ${SLICE}, ${RUN_PREFIX}, ${K}
-- Substitute before running, e.g.:
--   sed 's/${SLICE}/medium/g; s/${RUN_PREFIX}/flink_ss/g; s/${K}/10/g' accuracy.sql | mysql ...
--
-- NOTE: bench/compute_metrics.py runs this logic in Python and writes
-- results back to ufms.bench_results automatically. Use this SQL file
-- for ad-hoc inspection only.

-- -------------------------------------------------------------------------
-- 1. Precision@K and Average Relative Error per (engine, algo, run_id, window_end)
-- NOTE: oracle is filtered to rank <= K so hits are against TRUE top-K only.
-- -------------------------------------------------------------------------
WITH
oracle AS (
    SELECT window_end, rank, cell_id, exact_cnt
    FROM   ufms.topk_oracle
    WHERE  slice = '${SLICE}'
      AND  rank  <= ${K}
),
predicted AS (
    SELECT window_end, engine, algo, run_id, rank, cell_id, approx_cnt
    FROM   ufms.topk_cells
    WHERE  run_id LIKE '${RUN_PREFIX}%'
      AND  rank  <= ${K}
),
-- Precision@K: |predicted ∩ oracle| / K
prec AS (
    SELECT
        p.engine,
        p.algo,
        p.run_id,
        p.window_end,
        COUNT(CASE WHEN o.cell_id IS NOT NULL THEN 1 END) * 1.0 / ${K} AS precision_at_k
    FROM      predicted p
    LEFT JOIN oracle    o
        ON  o.window_end = p.window_end
        AND o.cell_id    = p.cell_id
    GROUP BY p.engine, p.algo, p.run_id, p.window_end
),
-- Average Relative Error: mean |est - true| / true for matched cells
are_tbl AS (
    SELECT
        p.engine,
        p.algo,
        p.run_id,
        p.window_end,
        AVG(ABS(p.approx_cnt - o.exact_cnt) * 1.0 / NULLIF(o.exact_cnt, 0)) AS are
    FROM      predicted p
    JOIN      oracle    o
        ON  o.window_end = p.window_end
        AND o.cell_id    = p.cell_id
    GROUP BY p.engine, p.algo, p.run_id, p.window_end
)
SELECT
    pr.engine,
    pr.algo,
    pr.run_id,
    COUNT(*)                             AS window_count,
    AVG(pr.precision_at_k)               AS mean_precision_at_k,
    STDDEV(pr.precision_at_k)            AS std_precision_at_k,
    AVG(ar.are)                          AS mean_are,
    STDDEV(ar.are)                       AS std_are,
    MIN(pr.precision_at_k)               AS min_precision,
    MAX(pr.precision_at_k)               AS max_precision
FROM      prec    pr
LEFT JOIN are_tbl ar
    ON  ar.engine     = pr.engine
    AND ar.algo       = pr.algo
    AND ar.run_id     = pr.run_id
    AND ar.window_end = pr.window_end
GROUP BY pr.engine, pr.algo, pr.run_id
ORDER BY mean_precision_at_k DESC;

-- -------------------------------------------------------------------------
-- 2. End-to-end latency: emit_t - window_end (seconds, multiply × 1000 → ms)
-- Interpretation: how long after event-time window close was result emitted?
-- -------------------------------------------------------------------------
SELECT
    engine,
    algo,
    run_id,
    COUNT(DISTINCT window_end)                                        AS windows_emitted,
    PERCENTILE_APPROX(
        (UNIX_TIMESTAMP(emit_t) - UNIX_TIMESTAMP(window_end)) * 1000,
        0.50)                                                         AS p50_latency_ms,
    PERCENTILE_APPROX(
        (UNIX_TIMESTAMP(emit_t) - UNIX_TIMESTAMP(window_end)) * 1000,
        0.95)                                                         AS p95_latency_ms,
    PERCENTILE_APPROX(
        (UNIX_TIMESTAMP(emit_t) - UNIX_TIMESTAMP(window_end)) * 1000,
        0.99)                                                         AS p99_latency_ms
FROM  ufms.topk_cells
WHERE run_id LIKE '${RUN_PREFIX}%'
GROUP BY engine, algo, run_id
ORDER BY engine, algo;

-- -------------------------------------------------------------------------
-- 3. Rank displacement: |pred_rank - true_rank| for matched cells
-- Proxy for Kendall-tau; exact tau computed in bench/compute_metrics.py
-- -------------------------------------------------------------------------
SELECT
    p.engine,
    p.algo,
    p.run_id,
    AVG(ABS(p.rank - o.rank))                              AS mean_rank_displacement,
    MAX(ABS(p.rank - o.rank))                              AS max_rank_displacement,
    SUM(CASE WHEN p.rank = o.rank THEN 1 ELSE 0 END) * 1.0
        / NULLIF(COUNT(*), 0)                              AS exact_rank_match_rate
FROM      ufms.topk_cells   p
JOIN      ufms.topk_oracle  o
    ON  o.window_end = p.window_end
    AND o.cell_id    = p.cell_id
    AND o.slice      = '${SLICE}'
    AND o.rank      <= ${K}
WHERE p.run_id LIKE '${RUN_PREFIX}%'
  AND p.rank    <= ${K}
GROUP BY p.engine, p.algo, p.run_id
ORDER BY mean_rank_displacement;
