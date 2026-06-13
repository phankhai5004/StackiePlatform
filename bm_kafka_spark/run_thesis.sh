#!/usr/bin/env bash
# Thesis benchmark runner — CSV-based producer (no live Doris dependency).
#
# Step 0: Export Doris slices to partitioned CSV once.
# Steps 1-7: All benchmarks use CSV files → removes ~900 rps SSCursor bottleneck.
#
# Usage:
#   bash bm_kafka_spark/run_thesis.sh 2>&1 | tee results/thesis_run.log
#
set -e
cd "$(dirname "$0")/.."

echo "=========================================="
echo " Thesis Benchmark Run — $(date)"
echo "=========================================="

# ── Step 0: Export slices to CSV (skip if already exported) ──────────────────
echo ""
echo "[STEP 0/7] Export Doris slices to partitioned CSV"

if [ ! -f data/small/manifest.json ]; then
    echo "  Exporting small slice (5 vehicles, 2025-06-20) → 12 partitions"
    uv run python bm_kafka_spark/export_to_csv.py --slice small --partitions 12
else
    echo "  small slice already exported (data/small/manifest.json exists)"
fi

if [ ! -f data/medium/manifest.json ]; then
    echo "  Exporting medium slice (50 vehicles, Jun 16-22) → 12 partitions"
    uv run python bm_kafka_spark/export_to_csv.py --slice medium --partitions 12
else
    echo "  medium slice already exported (data/medium/manifest.json exists)"
fi

if [ ! -f data/large/manifest.json ]; then
    echo "  Exporting large slice (all vehicles, Jun 2025, 5M row cap) → 12 partitions"
    uv run python bm_kafka_spark/export_to_csv.py --slice large --partitions 12 --max-rows 5000000
else
    echo "  large slice already exported (data/large/manifest.json exists)"
fi

echo "  CSV export done."
cat data/small/manifest.json  | python3 -c "import json,sys; m=json.load(sys.stdin); print(f'  small:  {m[\"total_rows\"]:>10,} rows, {m[\"n_partitions\"]} partitions')"
cat data/medium/manifest.json | python3 -c "import json,sys; m=json.load(sys.stdin); print(f'  medium: {m[\"total_rows\"]:>10,} rows, {m[\"n_partitions\"]} partitions')"
cat data/large/manifest.json  | python3 -c "import json,sys; m=json.load(sys.stdin); print(f'  large:  {m[\"total_rows\"]:>10,} rows, {m[\"n_partitions\"]} partitions')"

# ── Step 1: Kafka raw throughput baseline ─────────────────────────────────────
echo ""
echo "[STEP 1/7] Kafka perf baseline (synthetic payloads, acks=1)"

uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 1000000 --msg-size 300 --rate 0 --acks 1 \
    --run-id thesis_kf_perf_unlimited_300b

uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 2000000 --msg-size 300 --rate 50000 --acks 1 \
    --run-id thesis_kf_perf_50k_300b

uv run python bm_kafka_spark/bench_kafka.py \
    --mode perf --msgs 1000000 --msg-size 300 --rate 10000 --acks 1 \
    --run-id thesis_kf_perf_10k_300b

# ── Step 2: Kafka realistic — large slice (CSV) ───────────────────────────────
echo ""
echo "[STEP 2/7] Kafka realistic: large slice (CSV, 3k rps, 120s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 3000 --duration 120 \
    --run-id thesis_kf_large_3k

echo ""
echo "[STEP 2/7] Kafka realistic: large slice (CSV, 10k rps, 120s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 10000 --duration 120 \
    --run-id thesis_kf_large_10k

# ── Step 3: Kafka realistic — medium slice (CSV) ──────────────────────────────
echo ""
echo "[STEP 3/7] Kafka realistic: medium slice (CSV, 10k rps, 90s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 10000 --duration 90 \
    --run-id thesis_kf_medium_10k

echo ""
echo "[STEP 3/7] Kafka realistic: medium slice (CSV, 50k rps, 90s)"
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 50000 --duration 90 \
    --run-id thesis_kf_medium_50k

# ── Step 4: Spark no-sink sweep (CSV producer auto-detected) ──────────────────
echo ""
echo "[STEP 4/7] Spark no-sink: 3k rps (medium slice, 21 cores)"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 120 \
    --run-id thesis_sp_nosink_3k --no-doris-sink --max-cores 21

echo ""
echo "[STEP 4/7] Spark no-sink: 10k rps"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --run-id thesis_sp_nosink_10k --no-doris-sink --max-cores 21

echo ""
echo "[STEP 4/7] Spark no-sink: 20k rps"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --run-id thesis_sp_nosink_20k --no-doris-sink --max-cores 21

# ── Step 5: Spark e2e with Doris sink (CSV producer) ─────────────────────────
echo ""
echo "[STEP 5/7] Spark e2e → Doris: 3k rps"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 120 \
    --run-id thesis_sp_e2e_3k --max-cores 21

echo ""
echo "[STEP 5/7] Spark e2e → Doris: 10k rps"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 10000 --duration 120 \
    --run-id thesis_sp_e2e_10k --max-cores 21

echo ""
echo "[STEP 5/7] Spark e2e → Doris: 20k rps"
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 20000 --duration 90 \
    --run-id thesis_sp_e2e_20k --max-cores 21

# ── Step 6: Correctness check ─────────────────────────────────────────────────
echo ""
echo "[STEP 6/7] Correctness: row counts in Doris"
uv run python - <<'PYEOF'
import pymysql, sys
sys.path.insert(0, ".")
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

db = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT,
                     user=DORIS_USER, password=DORIS_PASS, database="ufms",
                     cursorclass=pymysql.cursors.DictCursor)
with db.cursor() as c:
    c.execute("""
        SELECT run_id, COUNT(*) AS row_count
        FROM ufms.anomalies
        WHERE run_id LIKE 'thesis_sp_e2e_%'
        GROUP BY run_id ORDER BY run_id
    """)
    print("\nDoris row counts:")
    for r in c.fetchall():
        print(f"  {r['run_id']:35s}  {r['row_count']:>10,}")
PYEOF

# ── Step 7: Visualize ─────────────────────────────────────────────────────────
echo ""
echo "[STEP 7/7] Generating figures"
uv run python bm_kafka_spark/viz_results.py --prefix thesis_

echo ""
echo "=========================================="
echo " Done — $(date)"
echo " Results → results/kafka/thesis_*.csv"
echo "           results/spark/thesis_*/"
echo " Figures  → results/figures/"
echo "=========================================="
