#!/usr/bin/env bash
# Network-condition sensitivity via TRANSPORT latency (producer -> Kafka ->
# consumer), the metric that actually responds to link impairment. A redesign of
# the earlier windowed-latency sweep, whose 300s-window-close latency (~60s)
# dwarfed any ms-scale link delay. This probe measures per-message delivery
# latency directly (bench/net_probe.py), independent of engine windowing, and is
# engine-agnostic (one sweep, not per-engine).
#
# Run FROM stackie1 (producer + probe co-located -> shared wall clock; intra-
# cluster SSH for netem on the broker nodes). netem auto-reverts per condition.
#
#   bash bench/run_net_latency.sh
#   DELAYS="0 50 100" LOSSES="" MEASURE_S=20 bash bench/run_net_latency.sh   # quick
set -uo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"
[[ -x "$KAFKA_HOME/bin/kafka-topics.sh" ]] || KAFKA_HOME=/home/khai/kafka

TOPIC="${TOPIC:-ufms.netprobe}"
RATE="${RATE:-5000}"
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"
DELAYS="${DELAYS:-0 25 50 100 150}"      # ms, one-way, on broker nodes
LOSSES="${LOSSES:-0 1 5 10}"             # %, at delay 0
NET_NODES="${NET_NODES:-stackie2 stackie3}"
WARM_S="${WARM_S:-20}"; SETTLE_S="${SETTLE_S:-10}"; MEASURE_S="${MEASURE_S:-30}"

RUN_ID="netlat_$(date +%s)"
OUT=results/net; mkdir -p "$OUT"
LOG="$OUT/${RUN_ID}.log"; SUMMARY="$OUT/${RUN_ID}_summary.csv"
log() { echo "[netlat] $(date '+%H:%M:%S') $*" | tee -a "$LOG"; }

net_apply() { for n in $NET_NODES; do bash bench/net_emulate.sh apply "$n" "$1" "${2:-0}" 0 $((SETTLE_S+MEASURE_S+30)) >>"$LOG" 2>&1; done; }
net_clear() { for n in $NET_NODES; do bash bench/net_emulate.sh clear "$n" >>"$LOG" 2>&1; done; }
PROD_WRAP=0
cleanup() { net_clear; kill "$PROD_WRAP" 2>/dev/null || true; pkill -P "$PROD_WRAP" 2>/dev/null || true; pkill -f "producer.py --ordered-dir ${ORDERED_DIR} --rate-rps ${RATE} --topic ${TOPIC}" 2>/dev/null || true; log "cleanup done"; }
trap cleanup EXIT INT TERM

"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server stackie1:9092 --create --topic "$TOPIC" \
  --partitions 12 --replication-factor 3 --config compression.type=zstd 2>/dev/null || true
net_clear
log "=== net latency sweep start run_id=$RUN_ID topic=$TOPIC delays=[$DELAYS] losses=[$LOSSES] ==="
[[ -d "$ORDERED_DIR" ]] || { log "ERROR: $ORDERED_DIR missing"; exit 1; }

# sustained looping real-time producer (stamps emit_t = wall clock)
nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE --topic '$TOPIC'; done" \
  > "$OUT/${RUN_ID}_producer.log" 2>&1 &
PROD_WRAP=$!
log "producer pid=$PROD_WRAP rate=${RATE}rps"
sleep "$WARM_S"

echo "condition,delay_ms,loss_pct,samples,transport_p50_ms,transport_p95_ms,transport_p99_ms" > "$SUMMARY"
probe() { "$PY" bench/net_probe.py --topic "$TOPIC" --seconds "$MEASURE_S" --label "$1"; }

for d in $DELAYS; do
  log "--- delay=${d}ms ---"; [[ "$d" != 0 ]] && net_apply "$d" 0; sleep "$SETTLE_S"
  IFS=, read -r _ cnt p50 p95 p99 <<< "$(probe d$d)"
  echo "delay,$d,0,$cnt,$p50,$p95,$p99" >> "$SUMMARY"
  log "delay=${d}ms -> n=$cnt p50=${p50} p95=${p95} p99=${p99} ms"
  net_clear; sleep 4
done
for l in $LOSSES; do
  log "--- loss=${l}% ---"; [[ "$l" != 0 ]] && net_apply 0 "$l"; sleep "$SETTLE_S"
  IFS=, read -r _ cnt p50 p95 p99 <<< "$(probe l$l)"
  echo "loss,0,$l,$cnt,$p50,$p95,$p99" >> "$SUMMARY"
  log "loss=${l}% -> n=$cnt p50=${p50} p95=${p95} p99=${p99} ms"
  net_clear; sleep 4
done
log "summary: $SUMMARY"
log "=== net latency sweep done ==="
