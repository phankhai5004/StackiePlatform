#!/usr/bin/env bash
# K7 — Kafka partition count sweep.
# Recreate temp topic with {4, 12, 24, 48} partitions, run K4-realistic-style
# perf-test against each via kafka-producer-perf-test.sh (Java, no Python bottleneck).
# Captures throughput + p50/p95/p99 latency per partition count.

set -uo pipefail
cd "$(dirname "$0")/.."

KAFKA=/opt/kafka
BS=stackie1:9092,stackie2:9092,stackie3:9092
LOG=results/kafka/k7_$(date +%Y%m%d_%H%M%S).log
REPS=3
RECORDS=300000
PAYLOAD=300
TARGET_RATE=30000   # bench at K4-realistic baseline rate

mkdir -p results/kafka
echo "=== K7 start $(date) ===" | tee -a "$LOG"

for parts in 4 12 24 48; do
  TOPIC="ufms.bench_k7_p${parts}"

  # cleanup any prior topic
  $KAFKA/bin/kafka-topics.sh --bootstrap-server $BS --delete --topic $TOPIC 2>/dev/null || true
  sleep 2
  $KAFKA/bin/kafka-topics.sh --bootstrap-server $BS --create --topic $TOPIC \
      --partitions $parts --replication-factor 3 \
      --config compression.type=zstd 2>&1 | tee -a "$LOG"

  for rep in $(seq 1 $REPS); do
    rid="k7_p${parts}_r${rep}_$(date +%s)"
    OUT=results/kafka/${rid}.txt
    echo ">>> $rid (partitions=$parts)" | tee -a "$LOG"
    $KAFKA/bin/kafka-producer-perf-test.sh \
        --topic $TOPIC \
        --num-records $RECORDS \
        --record-size $PAYLOAD \
        --throughput $TARGET_RATE \
        --producer-props \
          bootstrap.servers=$BS \
          acks=1 \
          compression.type=zstd \
          batch.size=131072 \
          linger.ms=20 \
        2>&1 | tee "$OUT" | tee -a "$LOG"
    sleep 2
  done

  # cleanup
  $KAFKA/bin/kafka-topics.sh --bootstrap-server $BS --delete --topic $TOPIC 2>/dev/null || true
  sleep 2
done

echo "=== K7 done $(date) ===" | tee -a "$LOG"
