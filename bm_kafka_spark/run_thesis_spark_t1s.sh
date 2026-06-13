#!/usr/bin/env bash
# Run all Spark thesis benchmarks with 1s trigger.
# thesis_sp_e2e_3k_t1s already done — skip it.
set -eo pipefail
cd "$(dirname "$0")/.."

echo "=========================================="
echo " Thesis Spark 1s-trigger — $(date)"
echo "=========================================="

# Clear stale checkpoints
rm -rf /tmp/checkpoints/bench_spark_thesis_sp_nosink_*_t1s \
       /tmp/checkpoints/bench_spark_thesis_sp_e2e_10k_t1s \
       /tmp/checkpoints/bench_spark_thesis_sp_e2e_20k_t1s

echo ""
echo "[1/5] no-sink 3k, 1s trigger"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 120 \
    --trigger-s 1 --run-id thesis_sp_nosink_3k_t1s --no-doris-sink --max-cores 21

echo ""
echo "[2/5] no-sink 10k, 1s trigger"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --trigger-s 1 --run-id thesis_sp_nosink_10k_t1s --no-doris-sink --max-cores 21

echo ""
echo "[3/5] no-sink 20k, 1s trigger"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --trigger-s 1 --run-id thesis_sp_nosink_20k_t1s --no-doris-sink --max-cores 21

echo ""
echo "[4/5] e2e 10k, 1s trigger"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --trigger-s 1 --run-id thesis_sp_e2e_10k_t1s --max-cores 21

echo ""
echo "[5/5] e2e 20k, 1s trigger"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --trigger-s 1 --run-id thesis_sp_e2e_20k_t1s --max-cores 21

echo ""
echo "[viz] Regenerating figures"
uv run python bm_kafka_spark/viz_results.py --prefix thesis_

echo ""
echo "=========================================="
echo " Done — $(date)"
echo "=========================================="
