#!/usr/bin/env bash
# Axis 1 (ingest throughput + freshness) across the size x cadence 2x2 grid, RAW shape,
# Doris (lambda) vs Iceberg (lakehouse), Spark-fed. For each store leg, replay each grid
# CSV into Kafka at each rate, n=REPS, via the validated run_platform.sh PHASE=ingest RAW=1.
# Profile-grouped (all iceberg cells under LAKEHOUSE, then all doris under LAMBDA) so the
# 15 GiB nodes host only one store at a time. Detach with nohup; DONE flag + log below.
#
#   SPARK_HOME=/home/hpcc/stackie/spark KAFKA_BIN=/home/hpcc/stackie/kafka/bin \
#     bash bench/run_raw_grid_stream.sh
#   CELLS="dense1m" RATES="20000" REPS=1 bash bench/run_raw_grid_stream.sh   # reduced smoke
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
LOG="results/platform/_raw_grid_stream.log"; OUT="results/platform"; mkdir -p "$OUT"
REPS="${REPS:-3}"
RATES="${RATES:-20000 100000}"
CELLS="${CELLS:-dense1m sparse1m dense10m sparse10m}"
BE_HOSTS="${BE_HOSTS:-bd-3 bd-4 bd-5 bd-6}"
declare -A DSN=( [dense1m]=raw_dense_1m [sparse1m]=raw_sparse_1m [dense10m]=raw_dense_10m [sparse10m]=raw_sparse_10m )
PB(){ echo "[gridstream] $(date '+%T') $*" | tee -a "$LOG"; }

start_lakehouse(){ PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12; }
start_lambda(){ PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done; }

ensure_csv(){ local cell="$1" ds="$2"
    if [ -d "data/$cell" ] && ls data/"$cell"/part-*.csv >/dev/null 2>&1; then return 0; fi
    PB "export CSV $cell ($ds)"; "$PY" bench/export_grid_csv.py --dataset "$ds" --out "data/$cell" >>"$LOG" 2>&1; }

run_leg(){ local sink="$1"
    for cell in $CELLS; do for rate in $RATES; do
        PB ">>> $sink $cell @${rate} (n=$REPS)"
        RAW=1 ENGINES=spark SINKS="$sink" RATES="$rate" REPS="$REPS" SLICE="$cell" PHASE=ingest \
            RUN_TAG="rawgrid_${cell}_${rate}" \
            bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN $sink $cell @$rate"
    done; done; }

PB "########## RAW GRID STREAM (A1) START reps=$REPS rates='$RATES' cells='$CELLS' ##########"
for cell in $CELLS; do ensure_csv "$cell" "${DSN[$cell]}"; done
start_lakehouse; run_leg iceberg
start_lambda;    run_leg doris
PB "########## RAW GRID STREAM (A1) DONE ##########"; touch "$OUT/_raw_grid_stream.DONE"
