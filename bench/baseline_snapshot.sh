#!/usr/bin/env bash
# §8.3 Cluster baseline snapshot — run once per benchmark campaign.
# Saves to results/baseline_<date>.txt
set -euo pipefail
OUT="results/baseline_$(date '+%Y%m%d_%H%M%S').txt"
mkdir -p results
exec > >(tee "$OUT") 2>&1

echo "=== BASELINE SNAPSHOT $(date) ==="
echo "--- OS / kernel ---"
uname -a

echo "--- CPU / RAM / disk (stackie1) ---"
lscpu | grep -E "Model name|CPU\(s\)|Thread|Socket"
free -m
df -h /

echo "--- Network ---"
ip link show | grep -E "^[0-9]:|ether" | head -8

echo "--- Kafka ---"
/opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server stackie1:9092 2>/dev/null | grep -m1 "id:"
/opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 --describe --topic ufms.telemetry 2>/dev/null | head -3

echo "--- Doris version ---"
mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT @@version_comment;" 2>/dev/null | grep -v Warning

echo "--- Spark version ---"
/opt/spark/bin/spark-submit --version 2>&1 | grep -i "version\|Spark" | head -2

echo "--- Flink version ---"
/opt/flink/bin/flink --version 2>/dev/null

echo "--- Python / uv ---"
python3 --version
uv --version

echo "--- git commit ---"
git -C /home/stackie/DATN rev-parse HEAD 2>/dev/null || echo "no git"

echo "--- Doris BEs ---"
mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SHOW BACKENDS\G" 2>/dev/null | grep -E "Host|Alive|Version" | head -12

echo "--- stackie2 CPU/RAM ---"
ssh stackie2 "lscpu | grep 'CPU(s):' | head -1; free -m | grep Mem" 2>/dev/null || echo "ssh unavailable"

echo "--- stackie3 CPU/RAM ---"
ssh stackie3 "lscpu | grep 'CPU(s):' | head -1; free -m | grep Mem" 2>/dev/null || echo "ssh unavailable"

echo "=== DONE: $OUT ==="
