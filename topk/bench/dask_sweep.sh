#!/bin/bash
# Dask distributed-BATCH accuracy + cost sweep (4th engine).
# Each run: sample cluster resources while the Dask batch job processes the slice,
# emit top-K to topk_cells, then score vs oracle via compute_metrics -> bench_results.
# Dask batch reads CSVs on the driver and scatters to workers (no Kafka/producer).
# Requires: Dask cluster up (scheduler stackie1:8786 + workers), Doris up.
set -u
cd "$(dirname "$0")/.."
export DASK_SCHEDULER="${DASK_SCHEDULER:-stackie1:8786}"
SLICE="${SLICE:-medium}"
K=10
RECORDS_IN=1095348           # medium slice total rows (manifest)
PAR=16                       # worker threads (2 workers x 8)
RUNS="${RUNS:-10}"
LOG=/tmp/dask_sweep.log

say(){ echo "[dask-sweep $(date +%H:%M:%S)] $*" | tee -a "$LOG"; }

one_run(){  # algo epsilon seed
  local algo="$1" eps="$2" seed="$3"
  local rid="dask_${algo}_eps${eps//./p}_${SLICE}_s${seed}_$(date +%Y%m%d_%H%M%S)"
  local out="results/dask/${rid}"; mkdir -p "$out"
  local ts_start; ts_start=$(date +%s)

  # resource sampler (engine=dask, all nodes)
  nohup uv run python bench/sample_resources.py --engine dask --run-id "$rid" \
       --out "${out}/resources.json" > "${out}/sampler.log" 2>&1 &
  local spid=$!
  sleep 2

  # the batch job
  DASK_SCHEDULER="$DASK_SCHEDULER" uv run python engines/dask/topk.py \
      --algo "$algo" --epsilon "$eps" --k "$K" --run-id "$rid" \
      --slice "$SLICE" --mode batch > "${out}/job.log" 2>&1
  local ts_end; ts_end=$(date +%s)

  kill -TERM "$spid" 2>/dev/null || true
  # sampler aggregates from 3 nodes over ssh on SIGTERM — wait until it finishes
  # writing cpu_pct_avg before parsing (fixed sleep raced the remote collect).
  for _w in $(seq 1 20); do
    grep -q "cpu_pct_avg" "${out}/resources.json" 2>/dev/null && break
    sleep 1
  done
  local cpu rss rssmax state
  cpu=$(python3 -c "import json;print(json.load(open('${out}/resources.json'))['cpu_pct_avg'])" 2>/dev/null||echo "")
  rss=$(python3 -c "import json;print(json.load(open('${out}/resources.json'))['rss_mb_avg'])" 2>/dev/null||echo "")
  rssmax=$(python3 -c "import json;print(json.load(open('${out}/resources.json'))['rss_mb_max'])" 2>/dev/null||echo "")
  [[ -f /tmp/state_mb_${rid}.txt ]] && state=$(cat /tmp/state_mb_${rid}.txt) || state=""

  uv run python bench/compute_metrics.py --run-id "$rid" --engine dask \
      --algo "$algo" --epsilon "$eps" --k "$K" --slice "$SLICE" \
      --rate 0 --par "$PAR" --seed "$seed" --ts-start "$ts_start" --ts-end "$ts_end" \
      --records-in "$RECORDS_IN" \
      ${cpu:+--cpu-pct-avg "$cpu"} ${rss:+--rss-mb-avg "$rss"} \
      ${rssmax:+--rss-mb-max "$rssmax"} ${state:+--state-mb "$state"} \
      >> "${out}/metrics.log" 2>&1
  say "$algo eps=$eps seed=$seed -> $(grep -oE 'P@K=[0-9.]+|precision[^,]*' ${out}/metrics.log | head -1)"
}

# S2: algorithm sweep at eps=0.01 (exact ss mg lc cms) + S1: eps sweep for ss
ALGOS="${ALGOS-exact ss mg lc cms}"
EPS_SWEEP="${EPS_SWEEP:-0.001 0.005 0.02 0.05}"   # 0.01 covered by S2 ss

say "START slice=$SLICE runs=$RUNS algos=[$ALGOS] eps_sweep=[$EPS_SWEEP]"
for algo in $ALGOS; do
  for seed in $(seq 1 "$RUNS"); do one_run "$algo" 0.01 "$seed"; done
done
if [[ "$EPS_SWEEP" != "none" && -n "$EPS_SWEEP" ]]; then
  for eps in $EPS_SWEEP; do
    for seed in $(seq 1 "$RUNS"); do one_run ss "$eps" "$seed"; done
  done
fi
say "ALL DONE"
