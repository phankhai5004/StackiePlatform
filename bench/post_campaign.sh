#!/usr/bin/env bash
# Autonomous post-campaign driver: waits for rerun_anomaly.sh (A1/A2) to finish, then
# runs C1 (cross-engine agreement) and B2 (concept drift). Self-paced so it can run
# unattended. C1 needs a DEDICATED accuracy-mode A2 (ordered replay) because the
# campaign's A2 is parallel-mode (flags legitimately differ by engine there); this run
# gives all three engines the identical event order, after which the correctness check
# compares their flags.
cd "$(dirname "$0")/.."
LOG="results/idea6/_post_campaign_$(date +%Y%m%d_%H%M%S).log"
{
echo "[post] waiting for campaign (rerun_anomaly.sh) to finish… $(date)"
while pgrep -f rerun_anomaly.sh >/dev/null 2>&1; do sleep 120; done
echo "[post] campaign finished $(date)"

echo "[post] ===== C1: dedicated accuracy-mode A2 (ewma_z x 3 engines, ordered) ====="
ACCURACY=1 RUNS=1 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  ANOMALY_ENGINES="spark python flink" \
  bash bench/run.sh --sweep a2 --slice medium

echo "[post] ===== C1: cross-engine flag agreement ====="
uv run python bench/anomaly_correctness.py --c1 --detector ewma_z --slice medium || true

echo "[post] ===== B2: concept-drift study (3 busiest cells) ====="
uv run python bench/anomaly_drift.py --slice medium --n-cells 3 || true

echo "[post] ALL DONE $(date)"
} 2>&1 | tee -a "$LOG"
echo "[post] log: $LOG"
