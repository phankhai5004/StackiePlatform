#!/usr/bin/env bash
# Clean re-run driver — full idea6 sweep with per-engine service isolation.
# Created 2026-06-09 after the stackie1 Kinsing miner invalidated May 22–Jun 7 runs.
# Phases: `all` = s1..s7 (spark+python), then Flink counterparts s1f + s2fsafe.
# Each bench/run.sh invocation is its own process, so a phase abort (set -e) does
# not kill later phases. bench_results was archived+truncated beforehand.
cd "$(dirname "$0")/.."
mkdir -p results/idea6
LOG="results/idea6/_rerun_clean_$(date +%Y%m%d_%H%M%S).log"
PHASES=(all s1f s2fsafe)
{
    echo "[rerun] START $(date)  phases=${PHASES[*]}  runs=5 slice=medium"
    for phase in "${PHASES[@]}"; do
        echo "[rerun] ========== PHASE $phase  start $(date) =========="
        bash bench/run.sh --sweep "$phase" --slice medium --runs 5
        echo "[rerun] ========== PHASE $phase  end $(date)  rc=$? =========="
    done
    echo "[rerun] ALL PHASES DONE $(date)"
} 2>&1 | tee -a "$LOG"
echo "[rerun] log: $LOG"
