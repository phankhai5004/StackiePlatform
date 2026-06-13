#!/usr/bin/env bash
# K8 / R1 — Broker-kill resilience test.
# 1. Start sustained producer at 10k rps into ufms.bench_k8 (12 parts, RF=3)
# 2. Start consumer group polling
# 3. After T=30s: SIGTERM kafka on stackie2 (one broker down, 2/3 ISR)
# 4. Sample lag every 2s
# 5. After T=90s: restart kafka on stackie2
# 6. Continue sampling until lag returns to 0 OR T=240s
# 7. Output: timeseries CSV + recovery summary

set -uo pipefail
cd "$(dirname "$0")/.."

KAFKA=/opt/kafka
BS=stackie1:9092,stackie2:9092,stackie3:9092
TOPIC=ufms.bench_k8
GROUP=k8_consumer
RUN_ID="k8_brokerkill_$(date +%s)"
LOG=results/kafka/${RUN_ID}.log
TIMESERIES=results/kafka/${RUN_ID}_timeseries.csv
mkdir -p results/kafka

echo "=== K8 start $(date) === run_id=$RUN_ID" | tee -a "$LOG"

# clean topic
$KAFKA/bin/kafka-topics.sh --bootstrap-server $BS --delete --topic $TOPIC 2>/dev/null || true
sleep 2
$KAFKA/bin/kafka-topics.sh --bootstrap-server $BS --create --topic $TOPIC \
    --partitions 12 --replication-factor 3 --config compression.type=zstd \
    2>&1 | tee -a "$LOG"

# reset consumer group
$KAFKA/bin/kafka-consumer-groups.sh --bootstrap-server $BS --delete --group $GROUP 2>/dev/null || true

# start producer at 10k rps for 240s = 2.4M records
echo "[$(date +%s)] starting producer 10k rps × 240s" | tee -a "$LOG"
$KAFKA/bin/kafka-producer-perf-test.sh \
    --topic $TOPIC --num-records 2400000 --record-size 300 \
    --throughput 10000 \
    --producer-props bootstrap.servers=$BS acks=all \
      compression.type=zstd batch.size=131072 linger.ms=20 \
    > results/kafka/${RUN_ID}_producer.log 2>&1 &
PROD_PID=$!
echo "producer PID=$PROD_PID" | tee -a "$LOG"

# start consumer in background (just to advance group offsets)
$KAFKA/bin/kafka-console-consumer.sh --bootstrap-server $BS --topic $TOPIC \
    --group $GROUP --from-beginning > /dev/null 2>&1 &
CONS_PID=$!
echo "consumer PID=$CONS_PID" | tee -a "$LOG"

# CSV header
echo "epoch_s,t_s,event,lag_total,under_replicated" > "$TIMESERIES"
T0=$(date +%s)

sample_lag() {
  local t=$(( $(date +%s) - T0 ))
  local lag=$($KAFKA/bin/kafka-consumer-groups.sh --bootstrap-server $BS \
              --describe --group $GROUP 2>/dev/null \
              | awk 'NR>2 && $5 ~ /^[0-9]+$/ {s+=$5} END{print s+0}')
  local ur=$($KAFKA/bin/kafka-topics.sh --bootstrap-server $BS \
             --describe --under-replicated-partitions 2>/dev/null | wc -l)
  echo "$(date +%s),$t,$1,$lag,$ur" >> "$TIMESERIES"
  echo "[t=${t}s] $1 lag=$lag under_replicated=$ur" | tee -a "$LOG"
}

# Phase 1 — healthy 30s
echo "Phase 1: healthy 0-30s" | tee -a "$LOG"
for i in 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15; do
  sample_lag healthy
  sleep 2
done

# Phase 2 — kill broker
echo "[$(date +%s)] >>> killing kafka on stackie2 <<<" | tee -a "$LOG"
ssh stackie2 "sudo systemctl stop kafka" &
KILL_PID=$!
sample_lag kill_issued
wait $KILL_PID
sample_lag kill_done

# Phase 3 — degraded 60s
echo "Phase 3: degraded 30-90s" | tee -a "$LOG"
for i in $(seq 1 30); do
  sample_lag degraded
  sleep 2
done

# Phase 4 — restore broker
echo "[$(date +%s)] >>> starting kafka on stackie2 <<<" | tee -a "$LOG"
ssh stackie2 "sudo systemctl start kafka" &
RESTORE_PID=$!
sample_lag restore_issued
wait $RESTORE_PID
sample_lag restore_done

# Phase 5 — recovery (poll until lag=0 or t>=240)
echo "Phase 5: recovery (until lag=0 or t=240)" | tee -a "$LOG"
while true; do
  T_NOW=$(( $(date +%s) - T0 ))
  if [ $T_NOW -ge 240 ]; then
    echo "[t=${T_NOW}s] timeout 240s reached" | tee -a "$LOG"
    break
  fi
  CUR_LAG=$($KAFKA/bin/kafka-consumer-groups.sh --bootstrap-server $BS \
            --describe --group $GROUP 2>/dev/null \
            | awk 'NR>2 && $5 ~ /^[0-9]+$/ {s+=$5} END{print s+0}')
  if [ "$CUR_LAG" -le 100 ] && [ $T_NOW -ge 100 ]; then
    echo "[t=${T_NOW}s] lag recovered (<=100)" | tee -a "$LOG"
    sample_lag recovered
    break
  fi
  sample_lag recovering
  sleep 2
done

# Cleanup
kill $CONS_PID 2>/dev/null || true
wait $PROD_PID 2>/dev/null || true

# Verify broker back up
sleep 5
sample_lag final
ssh stackie2 "systemctl is-active kafka" | tee -a "$LOG"

# Summary
KILL_T=$(grep -m1 ',kill_done,' "$TIMESERIES" | cut -d, -f2)
RECOV_T=$(grep -m1 ',recovered,' "$TIMESERIES" | cut -d, -f2)
PEAK_LAG=$(awk -F, 'NR>1 {if($4>m) m=$4} END {print m}' "$TIMESERIES")
echo "=== K8 SUMMARY ===" | tee -a "$LOG"
echo "kill_done at t=${KILL_T}s" | tee -a "$LOG"
echo "recovered at t=${RECOV_T:-not-reached}s" | tee -a "$LOG"
echo "peak_lag=$PEAK_LAG" | tee -a "$LOG"
echo "Timeseries: $TIMESERIES" | tee -a "$LOG"
echo "=== K8 done $(date) ===" | tee -a "$LOG"
