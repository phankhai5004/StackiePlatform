#!/usr/bin/env bash
# Axis-1 re-run driver (ingest throughput + FAIR freshness) -- docs/platform_benchmark_plan.md.
# Re-runs after the freshness-probe fix (iceberg now measures emit->visible like doris, not the
# inter-commit interval) + the listing-free sampler + fresh per-run iceberg tables. Profile-grouped
# so Doris (lambda) and Gravitino (lakehouse) never co-tenant the 15 GiB nodes.
#   RATES / REPS overridable; defaults are the full matrix.
set -uo pipefail
cd "$(dirname "$0")/.."
LOG="results/platform/_axis1_rerun.log"
RATES="${RATES:-3000 10000 20000 100000}"; REPS="${REPS:-3}"
PB() { echo "[axis1] $(date '+%F %T') $*" | tee -a "$LOG"; }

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
    # wait for BEs queryable
    for i in $(seq 1 18); do
        out=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>&1 | tail -1)
        echo "$out" | grep -q '^1$' && break; sleep 10
    done
}

PB "########## AXIS 1 RE-RUN START (rates=[$RATES] reps=$REPS) ##########"

# ── Lakehouse leg (iceberg spark+flink) ──────────────────────────────────────────
start_lakehouse
PB ">>> ICEBERG ingest (fresh per-run tables + fair freshness)"
SINKS=iceberg ENGINES="spark flink" RATES="$RATES" REPS="$REPS" PHASE=ingest CODEC=zstd \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN iceberg ingest nonzero"

# ── Lambda leg (doris spark+flink) ───────────────────────────────────────────────
start_lambda
PB ">>> DORIS ingest"
SINKS=doris ENGINES="spark flink" RATES="$RATES" REPS="$REPS" PHASE=ingest CODEC=zstd \
    bash bench/run_platform.sh >>"$LOG" 2>&1 || PB "WARN doris ingest nonzero"

PB "########## AXIS 1 RE-RUN DONE ##########"
PB "next: archive old ingest dirs, TRUNCATE+reload, viz"
touch results/platform/_axis1_rerun.DONE
