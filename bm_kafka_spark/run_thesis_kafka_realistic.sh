#!/usr/bin/env bash
# Rerun Kafka realistic steps (2-3) with fixed CSV-based multi-threaded producer.
# Steps 1 (perf) and 4-7 (Spark) assumed already done.
set -eo pipefail
cd "$(dirname "$0")/.."

echo "=========================================="
echo " Thesis Kafka Realistic (CSV) — $(date)"
echo "=========================================="

# ── Step 2: Kafka realistic — large slice (CSV) ───────────────────────────────
echo ""
echo "[STEP 2a] Kafka realistic: large slice (CSV, 3k rps, 120s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 3000 --duration 120 \
    --run-id thesis_kf_large_3k

echo ""
echo "[STEP 2b] Kafka realistic: large slice (CSV, 10k rps, 120s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 10000 --duration 120 \
    --run-id thesis_kf_large_10k

# ── Step 3: Kafka realistic — medium slice (CSV) ──────────────────────────────
echo ""
echo "[STEP 3a] Kafka realistic: medium slice (CSV, 10k rps, 90s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 10000 --duration 90 \
    --run-id thesis_kf_medium_10k

echo ""
echo "[STEP 3b] Kafka realistic: medium slice (CSV, 50k rps, 90s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 50000 --duration 90 \
    --run-id thesis_kf_medium_50k

# ── Regenerate figures ────────────────────────────────────────────────────────
echo ""
echo "[STEP 7] Regenerating figures"
uv run python bm_kafka_spark/viz_results.py --prefix thesis_

echo ""
echo "=========================================="
echo " Done — $(date)"
echo " Results → results/kafka/thesis_kf_*.csv"
echo " Figures  → results/figures/"
echo "=========================================="
