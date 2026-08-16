#!/usr/bin/env bash
# Benchmark: Python vs Spark consuming same Kafka data.
# 1. Publish top-300 vehicles (medium slice) to ufms.telemetry at full speed
# 2. Python consumer reads from beginning → waits lag=0 → stops
# 3. Spark consumer reads from beginning → waits lag=0 → stops
# 4. Accuracy comparison printed from Doris
#
# Usage:
#   bash bench/bench_kafka.sh
#   bash bench/bench_kafka.sh --vehicles 300 --algo ss
#   bash bench/bench_kafka.sh --skip-produce   # if data already in Kafka

set -euo pipefail
cd "$(dirname "$0")/.."

source .venv/bin/activate
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$PATH"

# ── params ────────────────────────────────────────────────────────────────────
VEHICLES=300
ALGO="ss"           # sketch algo for both engines
EPSILON="0.01"
K=10
SLICE="medium"
TOPIC="ufms.telemetry"
KAFKA_BS="stackie1:9092,stackie2:9092,stackie3:9092"
SKIP_PRODUCE=0
LAG_TIMEOUT=600     # seconds to wait for consumer lag=0

while [[ $# -gt 0 ]]; do
    case "$1" in
        --vehicles)    VEHICLES="$2";   shift 2 ;;
        --algo)        ALGO="$2";       shift 2 ;;
        --skip-produce) SKIP_PRODUCE=1; shift   ;;
        *) echo "unknown arg $1"; exit 1 ;;
    esac
done

TS=$(date '+%Y%m%d_%H%M%S')
RUN_PY="bench300_python_${TS}"
RUN_SP="bench300_spark_${TS}"
GROUP_PY="bench-python-${TS}"
GROUP_SP="bench-spark-${TS}"

mkdir -p results/bench_kafka

log() { echo "[bench] $(date '+%H:%M:%S') $*"; }

# ── helper: wait until consumer group lag = 0 ─────────────────────────────────
wait_lag_zero() {
    local group="$1" timeout="$2"
    log "waiting for $group lag=0 (timeout ${timeout}s)…"
    local elapsed=0
    while [[ $elapsed -lt $timeout ]]; do
        local lag
        lag=$(/opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server "$KAFKA_BS" \
            --describe --group "$group" 2>/dev/null \
            | awk 'NR>1 && $5 ~ /^[0-9]+$/ {sum+=$5} END {print sum+0}')
        log "  group=$group lag=$lag"
        [[ "$lag" -eq 0 ]] && return 0
        sleep 10
        elapsed=$((elapsed + 10))
    done
    log "WARNING: timeout waiting for $group"
    return 1
}

# Wait until row count in topk_cells for given run_id stops growing
wait_doris_stable() {
    local run_id="$1" timeout="$2"
    log "waiting for Doris rows stable (run_id=$run_id)…"
    local prev=0 stable=0 elapsed=0
    while [[ $elapsed -lt $timeout ]]; do
        local cnt
        cnt=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms --batch \
            -e "SELECT COUNT(*) FROM topk_cells WHERE run_id='${run_id}'" \
            2>/dev/null | tail -1)
        log "  run_id=$run_id rows=$cnt"
        if [[ "$cnt" -gt 0 && "$cnt" -eq "$prev" ]]; then
            stable=$((stable + 15))
            [[ $stable -ge 30 ]] && { log "  stable — done"; return 0; }
        else
            stable=0
        fi
        prev="$cnt"
        sleep 15
        elapsed=$((elapsed + 15))
    done
    log "WARNING: timeout waiting for $run_id to stabilize"
    return 1
}

# ── step 1: produce ───────────────────────────────────────────────────────────
if [[ $SKIP_PRODUCE -eq 0 ]]; then
    log "=== STEP 1: producing ${VEHICLES} vehicles to Kafka ==="
    uv run python engines/producer/producer.py \
        --slice "$SLICE" \
        --vehicle-limit "$VEHICLES" \
        --rate-rps 0 \
        --topic "$TOPIC" \
        2>&1 | tee results/bench_kafka/producer_${TS}.log
    log "produce done"
else
    log "=== STEP 1: skipped (--skip-produce) ==="
fi

# ── step 2: python consumer ───────────────────────────────────────────────────
log "=== STEP 2: starting Python consumer (run_id=$RUN_PY) ==="

# Override consumer group in topk.py via env — we patch the group via run_id
# engines/python/topk.py uses group.id = "topk-python-{run_id}"
nohup uv run python engines/python/topk.py \
    --algo "$ALGO" \
    --epsilon "$EPSILON" \
    --k "$K" \
    --run-id "$RUN_PY" \
    --topic "$TOPIC" \
    > results/bench_kafka/python_${TS}.log 2>&1 &
PY_PID=$!
log "Python consumer PID=$PY_PID"

wait_lag_zero "topk-python-${RUN_PY}" "$LAG_TIMEOUT" || true
sleep 15   # let it emit final windows

kill "$PY_PID" 2>/dev/null || true
log "Python consumer stopped"

# ── step 3: spark consumer ────────────────────────────────────────────────────
log "=== STEP 3: starting Spark consumer (run_id=$RUN_SP) ==="

nohup spark-submit \
    --master "spark://stackie1:7077" \
    --conf "spark.sql.shuffle.partitions=12" \
    engines/spark/topk.py \
    --algo "$ALGO" \
    --epsilon "$EPSILON" \
    --k "$K" \
    --run-id "$RUN_SP" \
    --topic "$TOPIC" \
    > results/bench_kafka/spark_${TS}.log 2>&1 &
SP_PID=$!
log "Spark consumer PID=$SP_PID"

sleep 30   # JVM warmup
# Detect completion via Doris row count stabilization (Spark group.id unpredictable)
wait_doris_stable "$RUN_SP" "$LAG_TIMEOUT" || true
sleep 15

kill "$SP_PID" 2>/dev/null || true
log "Spark consumer stopped"

# ── step 4: accuracy comparison ───────────────────────────────────────────────
log "=== STEP 4: accuracy comparison ==="

mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms --batch 2>/dev/null -e "
SELECT
    'python'                                  AS engine,
    p.algo,
    COUNT(DISTINCT p.window_end)              AS windows,
    ROUND(AVG(CASE WHEN e.cell_id IS NOT NULL THEN 1.0 ELSE 0.0 END), 4) AS precision_at_k,
    ROUND(AVG(CASE WHEN e.cell_id IS NOT NULL
                   THEN ABS(p.approx_cnt - e.approx_cnt)*1.0 / NULLIF(e.approx_cnt,0)
                   ELSE NULL END), 6)          AS are
FROM topk_cells p
LEFT JOIN topk_cells e
    ON e.run_id='${RUN_PY}' AND e.algo='exact'
    AND e.window_end=p.window_end AND e.cell_id=p.cell_id
WHERE p.run_id='${RUN_PY}' AND p.algo='${ALGO}'
GROUP BY p.algo

UNION ALL

SELECT
    'spark'                                   AS engine,
    p.algo,
    COUNT(DISTINCT p.window_end)              AS windows,
    ROUND(AVG(CASE WHEN e.cell_id IS NOT NULL THEN 1.0 ELSE 0.0 END), 4) AS precision_at_k,
    ROUND(AVG(CASE WHEN e.cell_id IS NOT NULL
                   THEN ABS(p.approx_cnt - e.approx_cnt)*1.0 / NULLIF(e.approx_cnt,0)
                   ELSE NULL END), 6)          AS are
FROM topk_cells p
LEFT JOIN topk_cells e
    ON e.run_id='${RUN_SP}' AND e.algo='exact'
    AND e.window_end=p.window_end AND e.cell_id=p.cell_id
WHERE p.run_id='${RUN_SP}' AND p.algo='${ALGO}'
GROUP BY p.algo;
"

log "=== done. run_ids: python=$RUN_PY  spark=$RUN_SP ==="
log "logs: results/bench_kafka/"
