#!/usr/bin/env bash
# Post-pivot anomaly campaign: 8 detectors, Spark + Python only (Flink dropped).
# Truncates the prediction/result tables (keeps the oracle), runs A1 quality in
# accuracy mode, scores time-series metrics, runs C1 (Spark vs Python agreement) and
# the drift study, then regenerates figures. Each bench/run.sh call is its own process.
cd "$(dirname "$0")/.."
LOG="results/idea6/_rerun_pivot_$(date +%Y%m%d_%H%M%S).log"
mkdir -p results/idea6
MYSQL="mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e"
DETS="ewma_z welford_z hst pagehinkley adwin holt_winters quantile loda"
{
echo "[pivot] START $(date)"
echo "[pivot] truncating result tables (oracle kept)"
$MYSQL "TRUNCATE TABLE cell_anomalies;"      2>/dev/null
$MYSQL "TRUNCATE TABLE anomaly_results;"     2>/dev/null
$MYSQL "TRUNCATE TABLE anomaly_ts_results;"  2>/dev/null

echo "[pivot] ===== A1: 8 detectors x {spark,python} accuracy mode (RUNS=3) ====="
ACCURACY=1 RUNS=3 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  A1_ENGINES="spark python" A1_DETECTORS="$DETS" \
  bash bench/run.sh --sweep a1 --slice medium

echo "[pivot] ===== time-series metrics per run ====="
for rid in $($MYSQL "SELECT run_id FROM anomaly_results WHERE slice='medium'" -N 2>/dev/null); do
  uv run python bench/anomaly_ts_metrics.py --run-id "$rid" --slice medium --write >/dev/null 2>&1 || true
done

echo "[pivot] ===== C1: dedicated accuracy A2 (ewma_z, spark+python) ====="
ACCURACY=1 RUNS=1 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  ANOMALY_ENGINES="spark python" \
  bash bench/run.sh --sweep a2 --slice medium
uv run python bench/anomaly_correctness.py --c1 --detector ewma_z --slice medium || true

echo "[pivot] ===== B2 drift ====="
uv run python bench/anomaly_drift.py --slice medium --n-cells 3 || true

echo "[pivot] ===== figures ====="
uv run python bench/viz_anomaly.py || true

echo "[pivot] ALL DONE $(date)"
} 2>&1 | tee -a "$LOG"
echo "[pivot] log: $LOG"
