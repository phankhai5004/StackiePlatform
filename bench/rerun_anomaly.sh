#!/usr/bin/env bash
# Phased driver for the anomaly-axis evaluation campaign (A1/A2).
# Mirrors bench/rerun_clean.sh: each bench/run.sh invocation is its own process so a
# set -e abort in one phase does not kill later phases. Tees to a timestamped log.
#
# Methodology split:
#   - A1 quality runs use ACCURACY mode (ordered replay, single partition, par=1):
#     deterministic, so reps confirm reproducibility (RUNS=3 is plenty, not 5).
#   - A2 systems runs use the normal parallel 12-partition path: real order variance,
#     so RUNS=5 for throughput/latency confidence intervals.
#   - Flink covers only the 3 Java detectors (no hst = River/Python only).
cd "$(dirname "$0")/.."
LOG="results/idea6/_rerun_anomaly_$(date +%Y%m%d_%H%M%S).log"
mkdir -p results/idea6
{
echo "[anom] START $(date)"

echo "[anom] ===== PHASE A1q-sp: quality accuracy spark+python 4 detectors (RUNS=3) ====="
ACCURACY=1 RUNS=3 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  A1_ENGINES="spark python" A1_DETECTORS="ewma_z welford_z hst pagehinkley" \
  bash bench/run.sh --sweep a1 --slice medium

echo "[anom] ===== PHASE A1q-flink: quality accuracy flink 3 detectors (RUNS=3) ====="
ACCURACY=1 RUNS=3 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  A1_ENGINES="flink" A1_DETECTORS="ewma_z welford_z pagehinkley" \
  bash bench/run.sh --sweep a1 --slice medium

echo "[anom] ===== PHASE A2sys: systems parallel 3 engines ewma_z (RUNS=5) ====="
RUNS=5 WARM_UP_S=60 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  ANOMALY_ENGINES="spark python flink" \
  bash bench/run.sh --sweep a2 --slice medium

echo "[anom] ===== POST: time-series metrics per run ====="
for rid in $(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -e \
    "SELECT run_id FROM anomaly_results WHERE slice='medium'" 2>/dev/null); do
  d="results/idea6/$rid"; mkdir -p "$d"
  uv run python bench/anomaly_ts_metrics.py --run-id "$rid" --slice medium \
    > "$d/ts_metrics.json" 2>/dev/null || true
done

echo "[anom] ALL PHASES DONE $(date)"
} 2>&1 | tee -a "$LOG"
echo "[anom] log: $LOG"
