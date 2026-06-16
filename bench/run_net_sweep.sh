#!/usr/bin/env bash
# Network-condition sensitivity sweep (Part C, mirrors streamline Figs. 6-7).
# One engine + sustained real-time producer; for each netem delay (and optional
# loss) applied on the broker/worker nodes, measure steady-state throughput,
# consumer lag, and end-to-end latency. Writes one summary row per condition for
# bench/viz_net_sensitivity.py.
#
#   bash bench/run_net_sweep.sh spark
#   DELAYS="0 25 50 100 150" LOSSES="" bash bench/run_net_sweep.sh flink
#
# Prerequisites: same as run_fault_recovery.sh, plus passwordless sudo for tc on
# the netem nodes. Drive this from stackie1 so the control path is intra-cluster.
# Each condition auto-reverts (net_emulate.sh TTL) as a safety net.
set -uo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate 2>/dev/null || true

ENGINE="${1:?usage: run_net_sweep.sh <spark|flink>}"
KAFKA_HOME="${KAFKA_HOME:-/home/khai/kafka}"
[[ -x "$KAFKA_HOME/bin/kafka-consumer-groups.sh" ]] || KAFKA_HOME=/opt/kafka
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
FLINK_HOME="${FLINK_HOME:-/opt/flink}"
PY="$(pwd)/.venv/bin/python"

BS=stackie1:9092,stackie2:9092,stackie3:9092
TOPIC="${TOPIC:-ufms.telemetry}"
RATE="${RATE:-20000}"
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"
DELAYS="${DELAYS:-0 25 50 100 150}"   # ms added per condition
LOSSES="${LOSSES:-}"                   # optional, e.g. "0 1 5 10" (% at delay=0)
NET_NODES="${NET_NODES:-stackie2 stackie3}"  # apply netem here (not stackie1)
SETTLE_S="${SETTLE_S:-20}"            # let condition take effect
MEASURE_S="${MEASURE_S:-40}"         # steady sampling window per condition
WARM_S="${WARM_S:-60}"

RUN_ID="net_${ENGINE}_$(date +%s)"
OUT=results/net; mkdir -p "$OUT"
LOG="$OUT/${RUN_ID}.log"
SUMMARY="$OUT/${RUN_ID}_summary.csv"

if [[ "$ENGINE" == "spark" ]]; then GROUP="topk-spark-${RUN_ID}"; else GROUP="topk-flinkj-${RUN_ID}"; fi
log() { echo "[net] $(date '+%H:%M:%S') $*" | tee -a "$LOG"; }

net_apply() { for n in $NET_NODES; do bash bench/net_emulate.sh apply "$n" "$1" "${2:-0}" 0 $((SETTLE_S+MEASURE_S+30)) >>"$LOG" 2>&1; done; }
net_clear() { for n in $NET_NODES; do bash bench/net_emulate.sh clear "$n" >>"$LOG" 2>&1; done; }

# Measure over MEASURE_S: throughput as Doris sink output rate (rows/s, the
# cross-engine progress signal; Spark keeps offsets in its checkpoint, not in a
# Kafka group), plus consumer-group lag (Flink-meaningful) and sink latency.
sink_count() {
  timeout 8 mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e \
    "SELECT COUNT(*) FROM topk_cells WHERE run_id='${RUN_ID}';" 2>/dev/null | awk '{print $1+0}'
}
measure() {  # $1=label  -> prints "thr lag p50 p95"
  local c0 c1 t0 t1 lagsum=0 n=0
  c0=$(sink_count); t0=$(date +%s)
  local end=$(( t0 + MEASURE_S ))
  while [[ $(date +%s) -lt $end ]]; do
    local l
    l=$("$KAFKA_HOME/bin/kafka-consumer-groups.sh" --bootstrap-server "$BS" --describe --group "$GROUP" 2>/dev/null \
        | awk 'NR>1 && $6 ~ /^[0-9]+$/ {s+=$6} END{print s+0}')
    lagsum=$((lagsum + ${l:-0})); n=$((n+1)); sleep 4
  done
  c1=$(sink_count); t1=$(date +%s)
  local dt=$(( t1-t0>0 ? t1-t0 : 1 ))
  local thr=$(( (${c1:-0}-${c0:-0}) / dt ))
  local lagavg=$(( n>0 ? lagsum/n : 0 ))
  # latency over the most recently emitted windows (window_end is a DATETIME;
  # comparing it to UNIX_TIMESTAMP() would mismatch type and timezone)
  local p50 p95
  read -r p50 p95 < <(timeout 8 mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e \
    "SELECT CAST(AVG(latency_ms) AS SIGNED), CAST(MAX(latency_ms) AS SIGNED) FROM topk_cells WHERE run_id='${RUN_ID}' AND window_end >= (SELECT MAX(window_end) FROM topk_cells WHERE run_id='${RUN_ID}') - INTERVAL ${MEASURE_S} SECOND;" 2>/dev/null | tr '\t' ' ')
  echo "${thr:-0} ${lagavg:-0} ${p50:-NA} ${p95:-NA}"
}

trap 'net_clear; log "trap: cleared netem"' EXIT INT TERM

log "=== net sweep start: engine=$ENGINE run_id=$RUN_ID delays=[$DELAYS] losses=[$LOSSES] ==="
[[ -d "$ORDERED_DIR" ]] || { log "ERROR: $ORDERED_DIR missing"; exit 1; }
net_clear

# start engine
if [[ "$ENGINE" == "spark" ]]; then
  rm -rf "/tmp/checkpoints/topk_${RUN_ID}"
  nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
    "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
    --conf spark.sql.shuffle.partitions=12 \
    engines/spark/topk.py --algo ss --epsilon 0.01 --k 10 --run-id "$RUN_ID" --topic "$TOPIC" \
    > "$OUT/${RUN_ID}_engine.log" 2>&1 &
  ENGINE_PID=$!
else
  SUBMIT=$("$FLINK_HOME/bin/flink" run -d -c topk.TopKJob engines/flink/java/topkj.jar \
    -p 12 --algo ss --epsilon 0.01 --k 10 --run-id "$RUN_ID" --parallelism 12 \
    --topic "$TOPIC" --window-size 300 --slide-size 10 --watermark 30 2>&1 | tee "$OUT/${RUN_ID}_engine.log")
  FLINK_JOB=$(echo "$SUBMIT" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
fi

# sustained looping real-time producer
nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE --topic '$TOPIC'; done" \
  > "$OUT/${RUN_ID}_producer.log" 2>&1 &
PROD_WRAP=$!

log "warm-up ${WARM_S}s"; sleep "$WARM_S"
echo "condition,delay_ms,loss_pct,throughput,lag_avg,lat_p50_ms,lat_p95_ms" > "$SUMMARY"

for d in $DELAYS; do
  log "--- delay=${d}ms ---"
  [[ "$d" != "0" ]] && net_apply "$d" 0
  sleep "$SETTLE_S"
  read -r thr lag p50 p95 < <(measure "delay_${d}")
  echo "delay,${d},0,${thr},${lag},${p50},${p95}" >> "$SUMMARY"
  log "delay=${d}ms -> thr=${thr}/s lag=${lag} p50=${p50}ms p95=${p95}ms"
  net_clear; sleep 5
done

for l in $LOSSES; do
  log "--- loss=${l}% ---"
  [[ "$l" != "0" ]] && net_apply 0 "$l"
  sleep "$SETTLE_S"
  read -r thr lag p50 p95 < <(measure "loss_${l}")
  echo "loss,0,${l},${thr},${lag},${p50},${p95}" >> "$SUMMARY"
  log "loss=${l}% -> thr=${thr}/s lag=${lag} p50=${p50}ms p95=${p95}ms"
  net_clear; sleep 5
done

# teardown
kill "$PROD_WRAP" 2>/dev/null || true; pkill -P "$PROD_WRAP" 2>/dev/null || true
pkill -f "engines/producer/producer.py --ordered-dir ${ORDERED_DIR}" 2>/dev/null || true
if [[ "$ENGINE" == "spark" ]]; then kill "${ENGINE_PID:-0}" 2>/dev/null || true
else [[ -n "${FLINK_JOB:-}" ]] && "$FLINK_HOME/bin/flink" cancel "$FLINK_JOB" 2>/dev/null || true; fi
log "summary: $SUMMARY"; log "=== net sweep done $(date) ==="
