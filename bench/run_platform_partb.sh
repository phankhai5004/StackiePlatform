#!/usr/bin/env bash
# Part-B campaign driver (docs/platform_benchmark_plan.md, post metric-fix re-run).
# Fills the gaps found during result inspection:
#   * Axis 4a faults at n>=3 with the fixed sampler (real recovery_s for iceberg+flink)
#   * rate 100k (Axis 1 ceiling, attempt-and-document)
#   * Axis 3 footprint re-measured with the fixed iceberg_footprint accounting, zstd + lz4
# Grouped by store profile so Doris (lambda) and Gravitino (lakehouse) never co-tenant the
# 15 GiB nodes. Each step is best-effort (continue on error); progress is in the log and in
# the per-run results/platform/<run_id>/ dirs. After this finishes: TRUNCATE platform_results,
# load_platform_results.py, viz_platform.py (see the tail of this script).
set -uo pipefail
cd "$(dirname "$0")/.."
LOG="results/platform/_partb_campaign.log"
PB() { echo "[partb] $(date '+%F %T') $*" | tee -a "$LOG"; }
NODES="stackie1 stackie2 stackie3"

FAULT_REPS="${FAULT_REPS:-3}"
ING_REPS="${ING_REPS:-3}"

start_lambda() {
    PB "=== bring up LAMBDA (doris up, gravitino down) ==="
    bash cluster/install_gravitino.sh stop >>"$LOG" 2>&1 || true
    bash cluster/bringup.sh start lambda >>"$LOG" 2>&1 || true
    sleep 15
}
start_lakehouse() {
    PB "=== bring up LAKEHOUSE (gravitino up, doris down) ==="
    ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    bash cluster/bringup.sh start lakehouse >>"$LOG" 2>&1 || true
    sleep 15
}

# one fault cell, repeated FAULT_REPS times
run_fault() {  # $1=sink $2=engine $3=fault $4=post_s
    local sink="$1" eng="$2" flt="$3" post="$4" r
    for r in $(seq 1 "$FAULT_REPS"); do
        PB "FAULT $sink/$eng/$flt rep $r/$FAULT_REPS (post=${post}s)"
        SINK="$sink" ENGINE="$eng" FAULT="$flt" RATE=20000 POST_FAULT_S="$post" \
            bash bench/run_platform_fault.sh "$flt" >>"$LOG" 2>&1 || PB "  WARN $sink/$eng/$flt rep$r returned nonzero"
    done
}

faults_for_sink() {  # $1=sink $2=post_s
    local sink="$1" post="$2"
    run_fault "$sink" spark worker-kill "$post"
    run_fault "$sink" spark broker-kill "$post"
    run_fault "$sink" spark netem       "$post"
    run_fault "$sink" flink tm-kill     "$post"
    run_fault "$sink" flink broker-kill "$post"
    run_fault "$sink" flink netem       "$post"
}

PB "########## PART B CAMPAIGN START (fault_reps=$FAULT_REPS ing_reps=$ING_REPS) ##########"

# ── LAMBDA leg (doris) ───────────────────────────────────────────────────────────
start_lambda
PB ">>> LAMBDA faults (post=180s; doris recovers fast)"
faults_for_sink doris 180
PB ">>> LAMBDA 100k ingest"
RATES=100000 REPS="$ING_REPS" SINKS=doris ENGINES="spark flink" PHASE=ingest \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN doris 100k ingest nonzero"
PB ">>> LAMBDA footprint zstd"
PHASE=footprint SINKS=doris ENGINES="spark flink" CODEC=zstd \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN doris footprint nonzero"

# ── LAKEHOUSE leg (iceberg) ──────────────────────────────────────────────────────
start_lakehouse
PB ">>> LAKEHOUSE faults (post=300s; iceberg commits slowly, needs a longer window to recover)"
faults_for_sink iceberg 300
PB ">>> LAKEHOUSE 100k ingest"
RATES=100000 REPS="$ING_REPS" SINKS=iceberg ENGINES="spark flink" PHASE=ingest \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN iceberg 100k ingest nonzero"
PB ">>> LAKEHOUSE footprint zstd (re-measured with fixed accounting)"
PHASE=footprint SINKS=iceberg ENGINES="spark flink" CODEC=zstd \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN iceberg footprint zstd nonzero"
PB ">>> LAKEHOUSE footprint lz4 (Axis 3 codec sweep)"
PHASE=footprint SINKS=iceberg ENGINES="spark flink" CODEC=lz4 \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN iceberg footprint lz4 nonzero"

PB "########## PART B CAMPAIGN DONE ##########"
PB "next: TRUNCATE platform_results; uv run python bench/load_platform_results.py; uv run python bench/viz_platform.py"
touch results/platform/_partb_campaign.DONE
