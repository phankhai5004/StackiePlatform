#!/usr/bin/env bash
# Axis 4a resilience on the grid 1M pair (dense-1M, sparse-1M) with rawgrid<cell> run_ids
# so bench/viz_platform.py::fig_grid_recovery picks them up (it needs run_id LIKE 'rawgrid%'
# + fault + slice=<cell>). worker-kill + broker-kill only (netem excluded). Spark-only.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"; export KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
source .venv/bin/activate 2>/dev/null || true
LOG="results/platform/_raw_grid_recovery.log"; OUT="results/platform"; mkdir -p "$OUT"
REPS="${REPS:-3}"; RATE="${RATE:-20000}"; PASSES="${PASSES:-9}"
CELLS="${CELLS:-dense1m sparse1m}"; FAULTS="${FAULTS:-worker-kill broker-kill}"
BE_HOSTS="${BE_HOSTS:-bd-3 bd-4 bd-5 bd-6}"
PB(){ echo "[gridrec] $(date '+%T') $*" | tee -a "$LOG"; }
start_lakehouse(){ PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12; }
start_lambda(){ PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done; }
run_leg(){ local sink="$1" cell fault seed
    for cell in $CELLS; do for fault in $FAULTS; do for seed in $(seq 1 "$REPS"); do
        PB ">>> $sink $cell $fault s$seed"
        RAW=1 RUN_TAG="rawgrid${cell}" SINK="$sink" ENGINE=spark FAULT="$fault" RATE="$RATE" PASSES="$PASSES" SLICE="$cell" \
            bash bench/run_platform_fault.sh >>"$LOG" 2>&1 || PB "WARN $sink/$cell/$fault/s$seed"
        [ "$fault" = broker-kill ] && sleep 45
    done; done; done; }
PB "########## GRID RECOVERY (1M pair) START reps=$REPS ##########"
start_lakehouse; run_leg iceberg
start_lambda;    run_leg doris
PB "########## GRID RECOVERY DONE ##########"; touch "$OUT/_raw_grid_recovery.DONE"
