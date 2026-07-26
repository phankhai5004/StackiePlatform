#!/usr/bin/env bash
# Axis 4a raw resilience campaign (docs/platform_benchmark_plan.md, 2026-07-12):
# {iceberg, doris} x {worker-kill, broker-kill, netem} x n=REPS, Spark leg only,
# raw pass-through sink at RATE events/s with the bounded-PASSES correctness producer.
# Profile-grouped (lakehouse first, then lambda) via the same service toggling the other
# raw campaign drivers use. Detach with setsid; progress + DONE flag in $LOG.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
PY="$(pwd)/.venv/bin/python"
LOG="results/platform/_raw_fault_campaign.log"
OUT="results/platform"
REPS="${REPS:-3}"
RATE="${RATE:-20000}"
# PASSES sized so the producer outlasts the sampler window (warmup 60 + pre 60 + post 300):
# 9 * 879441 rows / 20k rps ~= 396 s of input vs the 360 s sampling window.
PASSES="${PASSES:-9}"
# thesis excludes netem from reported A4a; also avoid tc/netem on the shared bd cluster
FAULTS="${FAULTS:-worker-kill broker-kill}"
BE_HOSTS="${BE_HOSTS:-bd-3 bd-4 bd-5 bd-6}"
PB() { echo "[rawfault] $(date '+%T') $*" | tee -a "$LOG"; }

start_lakehouse() {
    PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12
}
start_lambda() {
    PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done
    # wait for 2 alive BEs before ingesting (precedent: run_raw_scale.sh)
    for i in $(seq 1 18); do
        n=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -N -B -e "SHOW BACKENDS;" 2>/dev/null | grep -c "true.*true" || true)
        [ "${n:-0}" -ge 2 ] && { PB "backends alive: $n"; break; }; sleep 10
    done
}

run_leg() {  # $1 = sink
    local sink="$1" fault seed
    for fault in $FAULTS; do
        for seed in $(seq 1 "$REPS"); do
            PB ">>> cell sink=$sink fault=$fault seed=$seed"
            RAW=1 RUN_TAG=rawplat SINK="$sink" ENGINE=spark FAULT="$fault" \
                RATE="$RATE" PASSES="$PASSES" \
                bash bench/run_platform_fault.sh >>"$LOG" 2>&1 \
                || PB "WARN cell failed: $sink/$fault/s$seed"
            local last; last=$(ls -dt "$OUT"/rawplat_${sink}_spark_${fault}_* 2>/dev/null | head -1)
            PB "cell done: $(tail -1 "$last/summary.csv" 2>/dev/null | cut -c1-220)"
            # broker heal settle: give the restarted broker time to rejoin ISR
            [ "$fault" = broker-kill ] && sleep 45
        done
    done
}

PB "########## RAW FAULT CAMPAIGN START (rate=$RATE reps=$REPS passes=$PASSES) ##########"
start_lakehouse
run_leg iceberg
start_lambda
run_leg doris
PB "########## RAW FAULT CAMPAIGN DONE ##########"
touch "$OUT/_raw_fault_campaign.DONE"
