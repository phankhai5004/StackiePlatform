#!/usr/bin/env bash
# Phase 2.5 Layer 3 — Doris sweep orchestrator.
# Runs D1 (batch sweep) + D2 (concurrency sweep), 3 reps each.
# Total ~18 runs, ~10 minutes wall time.

set -uo pipefail
cd "$(dirname "$0")/.."

ROWS_D1=200000
ROWS_D2=200000
REPS=3
LOG=results/doris/sweep_$(date +%Y%m%d_%H%M%S).log
mkdir -p results/doris

echo "=== D-sweep start $(date) ===" | tee -a "$LOG"

# D1 — batch sweep
for batch in 500 5000 50000; do
  for rep in $(seq 1 $REPS); do
    rid="d1_b${batch}_r${rep}_$(date +%s)"
    echo ">>> $rid" | tee -a "$LOG"
    uv run python bm_kafka_spark/bench_doris.py \
        --test D1-batch --batch $batch --rows $ROWS_D1 \
        --run-id "$rid" 2>&1 | tail -20 | tee -a "$LOG"
    sleep 3
  done
done

# D2 — concurrency sweep
for conc in 1 3 12; do
  for rep in $(seq 1 $REPS); do
    rid="d2_c${conc}_r${rep}_$(date +%s)"
    echo ">>> $rid" | tee -a "$LOG"
    uv run python bm_kafka_spark/bench_doris.py \
        --test D2-conc --batch 5000 --rows $ROWS_D2 \
        --concurrency $conc --run-id "$rid" 2>&1 | tail -20 | tee -a "$LOG"
    sleep 3
  done
done

echo "=== D-sweep done $(date) ===" | tee -a "$LOG"
echo "Log: $LOG"
