#!/usr/bin/env bash
# Run only Spark steps (4-7) for thesis benchmark.
# Assumes steps 1-3 (Kafka) already completed.
set -eo pipefail
cd "$(dirname "$0")/.."

# ── Wait for Spark cluster to be ready ────────────────────────────────────────
echo "Checking Spark cluster health..."
for i in $(seq 1 30); do
    ALIVE=$(ssh stackie1 "curl -s http://localhost:8090/json/" 2>/dev/null | \
        python3 -c "import json,sys; d=json.load(sys.stdin); \
        print(len([w for w in d.get('workers',[]) if w.get('state')=='ALIVE']))" 2>/dev/null || echo 0)
    if [ "$ALIVE" -ge 3 ]; then
        echo "  Spark ready: ${ALIVE}/3 workers alive"
        break
    fi
    echo "  Waiting for workers ($ALIVE/3 alive)... attempt $i/30"
    sleep 5
done
if [ "${ALIVE:-0}" -lt 3 ]; then
    echo "ERROR: Spark cluster not ready after 150s (only $ALIVE workers alive)"
    exit 1
fi

echo "=========================================="
echo " Thesis Spark Steps (4-7) — $(date)"
echo "=========================================="

# ── Clear stale checkpoints ───────────────────────────────────────────────────
echo "Clearing stale thesis checkpoints..."
rm -rf /tmp/checkpoints/bench_spark_thesis_*
echo "  done"

# ── Step 4: Spark no-sink sweep ───────────────────────────────────────────────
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

# ── Step 5: Spark e2e with Doris sink ────────────────────────────────────────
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
echo " Spark results → results/spark/thesis_*/"
echo " Figures       → results/figures/"
echo "=========================================="
