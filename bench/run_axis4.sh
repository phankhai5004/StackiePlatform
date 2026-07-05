#!/usr/bin/env bash
# Axis-4a fault-recovery re-run (full, n>=3) -- docs/platform_benchmark_plan.md.
# Uses the fixed smoothed-rate recovery derivation + listing-free iceberg sampler
# (platform_sampler.py), so it runs correctly even against the bloated iceberg sink
# tables. Profile-grouped so Doris (lambda) and Gravitino (lakehouse) never co-tenant.
set -uo pipefail
cd "$(dirname "$0")/.."
LOG="results/platform/_axis4_rerun.log"
FAULT_REPS="${FAULT_REPS:-3}"
PB() { echo "[axis4] $(date '+%F %T') $*" | tee -a "$LOG"; }

start_lakehouse() {
    PB "=== bring up LAKEHOUSE (gravitino up, doris down) ==="
    ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    bash cluster/install_gravitino.sh start >>"$LOG" 2>&1 || true
    sleep 12
}
start_lambda() {
    PB "=== bring up LAMBDA (doris up, gravitino down) ==="
    bash cluster/install_gravitino.sh stop >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true
    sleep 12
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do
        mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10
    done
}

run_fault() {  # $1=sink $2=engine $3=fault $4=post_s
    local sink="$1" eng="$2" flt="$3" post="$4" r
    for r in $(seq 1 "$FAULT_REPS"); do
        PB "FAULT $sink/$eng/$flt rep $r/$FAULT_REPS (post=${post}s)"
        SINK="$sink" ENGINE="$eng" FAULT="$flt" RATE=20000 POST_FAULT_S="$post" \
            bash bench/run_platform_fault.sh "$flt" >>"$LOG" 2>&1 || PB "  WARN $sink/$eng/$flt rep$r nonzero"
    done
}
faults_for_sink() {  # $1=sink $2=post_s
    run_fault "$1" spark worker-kill "$2"
    run_fault "$1" spark broker-kill "$2"
    run_fault "$1" spark netem       "$2"
    run_fault "$1" flink tm-kill     "$2"
    run_fault "$1" flink broker-kill "$2"
    run_fault "$1" flink netem       "$2"
}

PB "########## AXIS 4a RE-RUN START (fault_reps=$FAULT_REPS) ##########"
start_lambda
PB ">>> DORIS faults (post=180s)"
faults_for_sink doris 180
start_lakehouse
PB ">>> ICEBERG faults (post=300s; iceberg commits slowly)"
faults_for_sink iceberg 300
PB "########## AXIS 4a RE-RUN DONE ##########"
touch results/platform/_axis4_rerun.DONE
