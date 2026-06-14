#!/usr/bin/env bash
# Benchmark harness — idea6 top-K streaming pipeline.
#
# Runs (engine × algo × epsilon × rate) sweeps per master plan §5 Phase 2.
# Each config runs RUNS=5 repetitions for 95% CI.
#
# Prerequisites:
#   1. Kafka topic ufms.telemetry exists (12 partitions)
#   2. ufms.topk_oracle populated: uv run python bench/oracle_build.py --slice medium
#   3. CSV slice exported: uv run python bm_kafka_spark/export_to_csv.py --slice medium
#   4. Flink cluster running: /opt/flink/bin/start-cluster.sh
#
# Usage:
#   bash bench/run.sh [--slice medium] [--k 10] [--dry-run]
#   bash bench/run.sh --sweep s1          # ε sweep on Flink only
#   bash bench/run.sh --sweep s2          # algo sweep
#   bash bench/run.sh --sweep s3          # engine comparison
#   bash bench/run.sh --sweep s4          # rate sweep
#   bash bench/run.sh --sweep s5          # K sweep
#   bash bench/run.sh --sweep s6          # window sweep (TODO)
#   bash bench/run.sh --sweep s7          # parallelism sweep

set -euo pipefail
cd "$(dirname "$0")/.."

# ── cluster env ──────────────────────────────────────────────────────────────
export FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$FLINK_HOME/bin:/opt/kafka/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true

KAFKA_TOPIC="ufms.telemetry"
KAFKA_BOOTSTRAP="stackie1:9092"

# ── defaults ─────────────────────────────────────────────────────────────────
SLICE="medium"
K=10
DRY_RUN=0
WARM_UP_S="${WARM_UP_S:-60}"
STEADY_STATE_S="${STEADY_STATE_S:-300}"
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-180}"
RUNS=5
SWEEP="all"

# Accuracy mode: deterministic, reproducible accuracy runs. Drives a single-thread
# time-ordered replay (producer --ordered-dir) into a SINGLE-partition topic with
# engine parallelism 1, so every engine sees events in the same event-time order.
# Same algo → same P@K/ARE across reps and comparable across engines. Throughput/
# latency sweeps leave this off (parallel 12-partition path). Off by default.
ACCURACY="${ACCURACY:-0}"
ACC_TOPIC="ufms.telemetry.acc"
ACC_ORDERED_DIR="${ACC_ORDERED_DIR:-data/medium_sorted}"

# OFAT baseline (master plan §5 Phase 2)
BASELINE_ENGINE="flink"
BASELINE_ALGO="ss"
BASELINE_EPSILON="0.01"
BASELINE_RATE=100000
BASELINE_PAR=12

# ── parse args ────────────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
    case "$1" in
        --slice)   SLICE="$2";  shift 2 ;;
        --k)       K="$2";      shift 2 ;;
        --dry-run) DRY_RUN=1;   shift   ;;
        --sweep)   SWEEP="$2";  shift 2 ;;
        --runs)    RUNS="$2";   shift 2 ;;
        --accuracy) ACCURACY=1; shift   ;;
        *) echo "[run.sh] unknown arg $1"; exit 1 ;;
    esac
done

mkdir -p "results/idea6" figures

# ── helpers ──────────────────────────────────────────────────────────────────
log() { echo "[run.sh] $(date '+%H:%M:%S') $*"; }

die() { echo "[run.sh] ERROR: $*" >&2; exit 1; }

# ── accuracy mode setup ───────────────────────────────────────────────────────
if [[ "$ACCURACY" == "1" ]]; then
    KAFKA_TOPIC="$ACC_TOPIC"                 # cascades to wipe + (passed) engines
    [[ -d "$ACC_ORDERED_DIR" ]] || die \
        "accuracy mode needs $ACC_ORDERED_DIR; run: uv run python bench/extract_medium_sorted.py"
    # Single-partition topic so Kafka preserves total order (create if missing).
    if ! /opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 \
            --describe --topic "$KAFKA_TOPIC" >/dev/null 2>&1; then
        log "creating single-partition accuracy topic $KAFKA_TOPIC"
        /opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 \
            --create --topic "$KAFKA_TOPIC" --partitions 1 --replication-factor 3 \
            --config 'compression.type=zstd' 2>/dev/null || true
    fi
    log "ACCURACY MODE: topic=$KAFKA_TOPIC (1 partition), ordered replay, parallelism=1"
fi

wait_lag_zero() {
    local group="$1" timeout="$2"
    log "waiting for group=$group lag=0 (timeout ${timeout}s)…"
    local t=0
    while [[ $t -lt $timeout ]]; do
        local lag
        lag=$(/opt/kafka/bin/kafka-consumer-groups.sh \
            --bootstrap-server stackie1:9092 \
            --describe --group "$group" 2>/dev/null \
            | awk 'NR>1 && $6 != "-" {sum+=$6} END {print sum+0}')
        if [[ "$lag" -eq 0 ]]; then
            log "lag=0 for $group"
            return 0
        fi
        log "  lag=$lag — sleeping 5s (${t}/${timeout})"
        sleep 5
        t=$((t + 5))
    done
    log "WARNING: drain timeout for $group (lag >0 after ${timeout}s)"
    return 1
}

# ── service isolation (per-engine; competing engine shut down) ────────────────
# Kafka + Doris are backbone + sink — always up, never touched here.
# Only ONE streaming engine (spark XOR flink) runs at a time so it gets the full
# node; python baseline runs with both down. Added 2026-06-09 after the stackie1
# cryptominer incident invalidated the May 22–Jun 7 runs (CPU/RAM contention).
spark_is_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1; }
flink_is_up() { pgrep -f 'StandaloneSessionClusterEntrypoint' >/dev/null 2>&1; }

spark_up() {
    spark_is_up && return 0
    log "[svc] starting Spark (master+workers)…"
    "$SPARK_HOME/sbin/start-master.sh"  >/dev/null 2>&1 || true
    "$SPARK_HOME/sbin/start-workers.sh" >/dev/null 2>&1 || true
    local i; for i in $(seq 1 20); do spark_is_up && break; sleep 2; done
    sleep 5
}
spark_down() {
    spark_is_up || pgrep -f '[d]eploy.worker.Worker' >/dev/null 2>&1 || return 0
    log "[svc] stopping Spark (master+workers)…"
    "$SPARK_HOME/sbin/stop-workers.sh" >/dev/null 2>&1 || true
    "$SPARK_HOME/sbin/stop-master.sh"  >/dev/null 2>&1 || true
    local i; for i in $(seq 1 15); do spark_is_up || break; sleep 2; done
    # graceful stop is async — force-kill any straggler master/workers cluster-wide
    for h in stackie1 stackie2 stackie3; do
        ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[d]eploy.master.Master'; pkill -9 -f '[d]eploy.worker.Worker'" 2>/dev/null || true
    done
    sleep 3
    spark_is_up && log "[svc] WARN: Spark still up after force-kill" || true
}
flink_up() {
    if ! flink_is_up; then
        log "[svc] starting Flink (JM+TMs)…"
        "$FLINK_HOME/bin/start-cluster.sh" >/dev/null 2>&1 || true
        local i; for i in $(seq 1 20); do flink_is_up && break; sleep 2; done
    fi
    # Wait for TaskManagers to register enough slots before returning, else the
    # first job submits with <par slots and fails ("Failed to submit JobGraph").
    # Use localhost REST (8081) — the public hostname is firewalled on 8081/8082.
    local need="${BASELINE_PAR:-12}" i tot
    for i in $(seq 1 40); do
        tot=$(curl -s --max-time 4 http://localhost:8081/overview 2>/dev/null | grep -oE '"slots-total":[0-9]+' | grep -oE '[0-9]+$')
        [[ "${tot:-0}" -ge "$need" ]] && { log "[svc] flink ready: ${tot} slots"; return 0; }
        sleep 3
    done
    log "[svc] WARN: flink slots <${need} after wait (got ${tot:-0})"
}
flink_down() {
    flink_is_up || pgrep -f '[T]askManagerRunner' >/dev/null 2>&1 || return 0
    log "[svc] stopping Flink (JM+TMs)…"
    "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
    local i; for i in $(seq 1 15); do flink_is_up || break; sleep 2; done
    # graceful stop is async — force-kill any straggler JM/TM cluster-wide
    for h in stackie1 stackie2 stackie3; do
        ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[S]tandaloneSessionClusterEntrypoint'; pkill -9 -f '[T]askManagerRunner'" 2>/dev/null || true
    done
    sleep 3
    flink_is_up && log "[svc] WARN: Flink still up after force-kill" || true
}
ensure_services() {
    local eng="$1"
    case "$eng" in
        spark)  flink_down; spark_up   ;;
        # python: only the heavy competitor (Flink TM ~4G) must be down. Leaving the
        # idle Spark cluster up avoids a spark_down→spark_up bounce on every
        # spark↔python alternation in s1/s2 (the bounce caused zombie-app core
        # starvation). Idle Spark master+worker ≈ 512m heap, negligible vs python baseline.
        python) flink_down              ;;
        flink)  spark_down; flink_up    ;;
        *) die "ensure_services: unknown engine $eng" ;;
    esac
    log "[svc] isolated for $eng: spark=$(spark_is_up && echo up || echo down) flink=$(flink_is_up && echo up || echo down)"
}

# ── per-run protocol (master plan §5 Phase 2) ─────────────────────────────────
run_single() {
    local engine="$1" algo="$2" epsilon="$3" rate="$4" par="$5" seed="$6"

    # Accuracy mode: pin parallelism to 1 so a single consumer task reads the
    # single-partition topic in offset order (== event-time order under ordered replay).
    if [[ "$ACCURACY" == "1" ]]; then par=1; fi

    local ts
    ts=$(date '+%Y%m%d_%H%M%S')
    local run_id="${engine}_${algo}_eps${epsilon//./p}_${rate}rps_k${K}_s${seed}_${ts}"
    local out_dir="results/idea6/${run_id}"
    mkdir -p "$out_dir"

    log "=== RUN: $run_id ==="
    if [[ $DRY_RUN -eq 1 ]]; then
        log "(dry-run) skipping"
        return
    fi

    local consumer_group="topk-${engine}-${run_id}"

    # Step 0: service isolation — bring up ONLY this engine, shut the competitor.
    ensure_services "$engine"

    # Step 1: delete topk_cells rows for this run_id (cleanup from any prior failed attempt)
    mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms --batch \
        -e "DELETE FROM topk_cells WHERE run_id = '${run_id}';" 2>/dev/null || true

    # Wipe all existing Kafka messages so engines start fresh (no stale data from prior runs).
    # Sets retention.ms=1 to trigger log cleaner, waits until earliest=end for all partitions,
    # then restores default retention.
    log "wiping Kafka topic…"
    /opt/kafka/bin/kafka-configs.sh --bootstrap-server stackie1:9092 \
        --alter --entity-type topics --entity-name "$KAFKA_TOPIC" \
        --add-config 'retention.ms=1,segment.ms=1' 2>/dev/null || true
    # Wait until all partitions' earliest offset = end offset (all messages deleted).
    # After 120s, force-advance low watermark using kafka-delete-records (handles stuck active segments).
    _wipe_start=$(date +%s)
    until {
        /opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server stackie1:9092 --topic "$KAFKA_TOPIC" --time -1 2>/dev/null > /tmp/_end.txt || true
        /opt/kafka/bin/kafka-get-offsets.sh \
            --bootstrap-server stackie1:9092 --topic "$KAFKA_TOPIC" --time -2 2>/dev/null > /tmp/_early.txt || true
        diff /tmp/_end.txt /tmp/_early.txt > /dev/null 2>&1
    }; do
        sleep 3
        # After 120s, force low watermark to end (active segment won't auto-delete)
        if (( $(date +%s) - _wipe_start > 120 )); then
            python3 -c "
import subprocess, json, sys
out = subprocess.check_output(['/opt/kafka/bin/kafka-get-offsets.sh','--bootstrap-server','stackie1:9092','--topic','${KAFKA_TOPIC}'], text=True)
parts = [{'topic':t,'partition':int(p),'offset':int(o)} for t,p,o in (l.strip().split(':') for l in out.strip().split('\n') if l.strip())]
json.dump({'partitions':parts,'version':1}, open('/tmp/_del.json','w'))
" 2>/dev/null || true
            /opt/kafka/bin/kafka-delete-records.sh \
                --bootstrap-server stackie1:9092 \
                --offset-json-file /tmp/_del.json 2>/dev/null || true
            # Sync temp files so diff passes on next iteration
            /opt/kafka/bin/kafka-get-offsets.sh \
                --bootstrap-server stackie1:9092 --topic "$KAFKA_TOPIC" --time -1 2>/dev/null > /tmp/_end.txt || true
            cp /tmp/_end.txt /tmp/_early.txt
            _wipe_start=$(date +%s)  # reset timer
        fi
    done
    /opt/kafka/bin/kafka-configs.sh --bootstrap-server stackie1:9092 \
        --alter --entity-type topics --entity-name "$KAFKA_TOPIC" \
        --delete-config 'retention.ms,segment.ms' 2>/dev/null || true
    log "Kafka topic wiped (earliest=end)"

    # Step 2: start engine
    local engine_pid="" flink_job_id=""
    local ts_start
    ts_start=$(date '+%s')

    case "$engine" in
        python)
            nohup uv run python engines/python/topk.py \
                --algo "$algo" --epsilon "$epsilon" --k "$K" --run-id "$run_id" \
                --topic "$KAFKA_TOPIC" \
                > "${out_dir}/engine.log" 2>&1 &
            engine_pid=$!
            ;;
        spark)
            nohup spark-submit \
                --master spark://stackie1:7077 \
                --conf spark.sql.shuffle.partitions=12 \
                engines/spark/topk.py \
                --algo "$algo" --epsilon "$epsilon" --k "$K" --run-id "$run_id" \
                --topic "$KAFKA_TOPIC" \
                > "${out_dir}/engine.log" 2>&1 &
            engine_pid=$!
            ;;
        flink)
            # Submit detached native-JVM job (no PyFlink/Beam); capture job ID.
            local submit_out
            submit_out=$("$FLINK_HOME/bin/flink" run -d \
                -c topk.TopKJob engines/flink/java/topkj.jar \
                -p "$par" \
                --algo "$algo" --epsilon "$epsilon" --k "$K" \
                --run-id "$run_id" --parallelism "$par" \
                --topic "$KAFKA_TOPIC" \
                --window-size "${WINDOW_SIZE_S:-300}" \
                --slide-size "${SLIDE_SIZE_S:-10}" \
                --watermark "${WATERMARK_S:-30}" \
                2>&1 | tee "${out_dir}/engine.log")
            flink_job_id=$(echo "$submit_out" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
            if [[ -z "$flink_job_id" ]]; then
                log "ERROR: could not get Flink job ID from submit output"
                log "submit output: $submit_out"
                return 1
            fi
            log "Flink job_id=$flink_job_id"
            ;;
    esac

    # Step 3: warm-up
    log "warming up ${WARM_UP_S}s…"
    sleep "$WARM_UP_S"

    # Step 4: start producer.
    # Accuracy mode: single-thread time-ordered replay (--ordered-dir) so events
    # reach the single-partition topic in chronological order → deterministic.
    # Otherwise: parallel vehicle-partitioned CSV mode (reproducible, rate-accurate).
    local prod_pid
    if [[ "$ACCURACY" == "1" ]]; then
        log "starting producer: ordered-dir=$ACC_ORDERED_DIR topic=$KAFKA_TOPIC rate=$rate"
        nohup uv run python engines/producer/producer.py \
            --ordered-dir "$ACC_ORDERED_DIR" --rate-rps "$rate" --topic "$KAFKA_TOPIC" \
            > "${out_dir}/producer.log" 2>&1 &
        prod_pid=$!
    else
        local csv_dir="data/${SLICE}"
        [[ -d "$csv_dir" ]] || die "CSV dir $csv_dir not found; run export_to_csv.py first"
        log "starting producer: csv_dir=$csv_dir rate=$rate"
        nohup uv run python engines/producer/producer.py \
            --csv-dir "$csv_dir" --rate-rps "$rate" --topic "$KAFKA_TOPIC" \
            > "${out_dir}/producer.log" 2>&1 &
        prod_pid=$!
    fi
    log "producer pid=$prod_pid"

    # Step 4b: start cluster resource sampler (covers the steady-state load window)
    local res_json="${out_dir}/resources.json"
    nohup uv run python bench/sample_resources.py \
        --engine "$engine" --run-id "$run_id" --out "$res_json" \
        > "${out_dir}/sampler.log" 2>&1 &
    local sampler_pid=$!
    log "resource sampler pid=$sampler_pid"

    # Step 5: steady state
    log "steady state ${STEADY_STATE_S}s…"
    sleep "$STEADY_STATE_S"
    local ts_end
    ts_end=$(date '+%s')

    # Step 5b: stop sampler → it aggregates + writes resources.json
    kill -TERM "$sampler_pid" 2>/dev/null || true
    sleep 4

    # Step 6: stop producer
    kill "$prod_pid" 2>/dev/null || true
    # count events produced (last line of producer.log)
    sleep 2
    local records_in
    records_in=$(grep -oP '[\d,]+(?= events in)' "${out_dir}/producer.log" | tail -1 | tr -d ',' || echo 0)

    # Step 7: drain — wait until consumer lag = 0
    wait_lag_zero "$consumer_group" "$DRAIN_TIMEOUT_S" || true

    # Post-drain: give Spark/Python time to emit remaining windows and flush sink.
    log "post-drain flush wait 30s…"
    sleep 30

    # Step 8: stop engine
    case "$engine" in
        flink)
            "$FLINK_HOME/bin/flink" cancel "$flink_job_id" 2>/dev/null || true
            log "cancelled Flink job $flink_job_id"
            ;;
        spark|python)
            [[ -n "$engine_pid" ]] && kill "$engine_pid" 2>/dev/null || true
            ;;
    esac
    sleep 5

    # Step 8b: parse sampled resources + sketch state
    local cpu_avg="" rss_avg="" rss_max="" state_mb=""
    if [[ -f "$res_json" ]]; then
        cpu_avg=$(python3 -c "import json;print(json.load(open('$res_json'))['cpu_pct_avg'])" 2>/dev/null || echo "")
        rss_avg=$(python3 -c "import json;print(json.load(open('$res_json'))['rss_mb_avg'])" 2>/dev/null || echo "")
        rss_max=$(python3 -c "import json;print(json.load(open('$res_json'))['rss_mb_max'])" 2>/dev/null || echo "")
        log "resources: cpu_avg=${cpu_avg}% rss_avg=${rss_avg}MB rss_max=${rss_max}MB"
    fi
    if [[ -f "/tmp/state_mb_${run_id}.txt" ]]; then
        state_mb=$(cat "/tmp/state_mb_${run_id}.txt" 2>/dev/null || echo "")
        log "sketch state_mb=${state_mb}"
    fi

    # Step 9: compute accuracy + write bench_results row
    log "computing metrics…"
    uv run python bench/compute_metrics.py \
        --run-id    "$run_id"   \
        --engine    "$engine"   \
        --algo      "$algo"     \
        --epsilon   "$epsilon"  \
        --k         "$K"        \
        --slice     "$SLICE"    \
        --rate      "$rate"     \
        --par       "$par"      \
        --seed      "$seed"     \
        --ts-start  "$ts_start" \
        --ts-end    "$ts_end"   \
        --records-in "${records_in:-0}" \
        ${cpu_avg:+--cpu-pct-avg "$cpu_avg"} \
        ${rss_avg:+--rss-mb-avg "$rss_avg"} \
        ${rss_max:+--rss-mb-max "$rss_max"} \
        ${state_mb:+--state-mb "$state_mb"} \
        >> "${out_dir}/metrics.log" 2>&1 && \
        cat "${out_dir}/metrics.log" || \
        log "WARNING: compute_metrics failed — check ${out_dir}/metrics.log"

    log "run $run_id done — logs: $out_dir/"
}

# ── sweeps (master plan §5 Phase 2) ──────────────────────────────────────────
log "=== idea6 benchmark sweep=$SWEEP slice=$SLICE K=$K runs=$RUNS ==="

run_sweep_n_reps() {
    local engine="$1" algo="$2" epsilon="$3" rate="$4" par="$5"
    for ((seed=1; seed<=RUNS; seed++)); do
        run_single "$engine" "$algo" "$epsilon" "$rate" "$par" "$seed"
    done
}

_run_s1() {
    # S1: ε sweep — Spark+Python, SS, all ε values
    log "--- S1: ε sweep (engines=spark,python algo=ss rate=$BASELINE_RATE) ---"
    for eps in 0.001 0.005 0.01 0.02 0.05; do
        for engine in spark python; do
            run_sweep_n_reps "$engine" ss "$eps" "$BASELINE_RATE" "$BASELINE_PAR"
        done
    done
}
_run_s2() {
    # S2: algo sweep — Spark+Python, all algos
    log "--- S2: algo sweep (engines=spark,python ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    for algo in exact ss mg cms lc; do
        for engine in spark python; do
            run_sweep_n_reps "$engine" "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
        done
    done
}
_run_s3() {
    # S3: engine comparison — Spark+Python only (Flink excluded)
    log "--- S3: engine comparison (algo=ss ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    for engine in spark python; do
        run_sweep_n_reps "$engine" ss "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}
_run_s4() {
    log "--- S4: rate sweep (algo=ss ε=$BASELINE_EPSILON) ---"
    for rate in 1000 10000 100000; do
        for engine in spark python; do
            run_sweep_n_reps "$engine" ss "$BASELINE_EPSILON" "$rate" "$BASELINE_PAR"
        done
    done
}
_run_s5() {
    log "--- S5: K sweep (engines=spark,python algo=ss ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    local _k_orig="$K"
    for kval in 5 10 50; do
        K="$kval"
        for engine in spark python; do
            run_sweep_n_reps "$engine" ss "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
        done
    done
    K="$_k_orig"
}
_run_s1topup() {
    # Top up S1 ε-sweep cells (Spark+Python SS) to n=10.
    # Current counts (2026-06-01): spark 13/7/23/5/5  python 8/5/21/5/4 across {0.001,0.005,0.01,0.02,0.05}
    # Need: spark +0/+3/+0/+5/+5 = 13; python +2/+5/+0/+5/+6 = 18; total 31.
    log "--- S1-topup: SS ε sweep to n=10 parity ---"
    local needs="spark:0.005:3 spark:0.02:5 spark:0.05:5 python:0.001:2 python:0.005:5 python:0.02:5 python:0.05:6"
    for spec in $needs; do
        local engine="${spec%%:*}"; local rest="${spec#*:}"
        local eps="${rest%%:*}";    local n="${rest##*:}"
        log ">>> S1-topup: $engine/ss/ε=$eps + $n reps"
        for ((i=1; i<=n; i++)); do
            local seed=$((200 + i))   # seeds 201+ avoid collision with S2-topup (101-106)
            run_single "$engine" ss "$eps" "$BASELINE_RATE" "$BASELINE_PAR" "$seed"
        done
    done
}
_run_s2topup() {
    # Top up S2 cells to n=10 parity. Existing counts (as of 2026-05-31):
    #   spark exact=10 ss=12 mg=4 cms=5 lc=5
    #   python exact=10 ss=10 mg=5 cms=5 lc=5
    # Target n=10 each. Plan = 6 spark mg + 5 spark cms + 5 spark lc + 5 python mg + 5 python cms + 5 python lc = 31 runs.
    log "--- S2-topup: rerun MG/CMS/LC to n=10 parity ---"
    # use high seeds to avoid collision with S2 (which used s1..s5)
    local needs="spark:mg:6 spark:cms:5 spark:lc:5 python:mg:5 python:cms:5 python:lc:5"
    for spec in $needs; do
        local engine="${spec%%:*}"
        local rest="${spec#*:}"
        local algo="${rest%%:*}"
        local n="${rest##*:}"
        log ">>> S2-topup: $engine/$algo + $n reps"
        for ((i=1; i<=n; i++)); do
            local seed=$((100 + i))  # seeds 101..n+100 avoid collision
            run_single "$engine" "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR" "$seed"
        done
    done
}
_run_s6() {
    # S6: watermark slack sweep — Spark only (Python baseline ignores watermark)
    log "--- S6: watermark sweep (engine=spark algo=ss ε=$BASELINE_EPSILON) ---"
    for wm in 0 15 30 60 120; do
        log ">>> S6: WATERMARK_S=$wm"
        WATERMARK_S=$wm run_sweep_n_reps spark ss "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}
_run_s7() {
    log "--- S7: parallelism sweep (algo=ss ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    for par in 4 8 12; do
        for engine in spark; do
            run_sweep_n_reps "$engine" ss "$BASELINE_EPSILON" "$BASELINE_RATE" "$par"
        done
    done
}

_run_s1f() {
    # S1f: ε sweep — Flink, SS, all ε (Flink counterpart of S1)
    log "--- S1f: ε sweep (engine=flink algo=ss rate=$BASELINE_RATE) ---"
    for eps in 0.001 0.005 0.01 0.02 0.05; do
        run_sweep_n_reps flink ss "$eps" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}
_run_s2f() {
    # S2f: algo sweep — Flink, all algos (Flink counterpart of S2)
    log "--- S2f: algo sweep (engine=flink ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    for algo in exact ss mg cms lc; do
        run_sweep_n_reps flink "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}
_run_s3f() {
    # S3f: single Flink SS cell — smoke / latency
    log "--- S3f: flink ss (ε=$BASELINE_EPSILON rate=$BASELINE_RATE) ---"
    run_sweep_n_reps flink ss "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
}
_run_flinkgap() {
    # Flink gap-fill. Cluster degrades after ~6 runs on tight nodes, so run ONE
    # algo per fresh-restarted cluster (3 reps fit the safe zone). Set the algo
    # list via FLINK_GAP_ALGOS (default lc mg exact). cms excluded (OOM).
    local algos="${FLINK_GAP_ALGOS:-lc mg exact}"
    log "--- flinkgap: $algos (ε=$BASELINE_EPSILON) ---"
    for algo in $algos; do
        run_sweep_n_reps flink "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}
_run_s2fsafe() {
    # S2f-safe: Flink algo sweep EXCLUDING cms (cms allocates a fixed w×d table
    # per window → ~60k sliding windows OOM the TM heap; ss/mg/lc/exact track
    # the ~50 real cells and fit). cms-on-Flink documented as an OOM limitation.
    log "--- S2f-safe: flink algo sweep (exact/ss/mg/lc, no cms) ---"
    for algo in exact ss mg lc; do
        run_sweep_n_reps flink "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR"
    done
}

_run_flinktopup() {
    # Targeted topup of the 5 Flink comparison cells left short by the 2026-06-11
    # memory-fragile metric query (run with Flink TMs on stackie1 only so the BE
    # nodes are free). Format algo:epsilon:reps. Seeds 301+ avoid collisions.
    log "--- flinktopup: fill deficient flink cells (stackie1-only TM) ---"
    local needs="ss:0.02:3 ss:0.05:3 exact:0.01:2 mg:0.01:2 lc:0.01:3"
    local spec algo rest eps n i seed
    for spec in $needs; do
        algo="${spec%%:*}"; rest="${spec#*:}"; eps="${rest%%:*}"; n="${rest##*:}"
        log ">>> flinktopup: flink/$algo/ε=$eps + $n reps"
        for ((i=1; i<=n; i++)); do
            seed=$((300 + i))
            run_single flink "$algo" "$eps" "$BASELINE_RATE" "$BASELINE_PAR" "$seed"
        done
    done
}

# Smoke: one rep per (engine, algo), no extra reps — for quick cross-engine
# equality checks (best run with --accuracy). Configure via env:
#   SMOKE_ENGINES (default "python spark flink"), SMOKE_ALGOS (default "exact").
_run_smoke() {
    local engines="${SMOKE_ENGINES:-python spark flink}"
    local algos="${SMOKE_ALGOS:-exact}"
    log "--- smoke: engines=[$engines] algos=[$algos] ε=$BASELINE_EPSILON ---"
    for algo in $algos; do
        for eng in $engines; do
            run_single "$eng" "$algo" "$BASELINE_EPSILON" "$BASELINE_RATE" "$BASELINE_PAR" 1
        done
    done
}

case "$SWEEP" in
all) _run_s1; _run_s2; _run_s3; _run_s4; _run_s5; _run_s6; _run_s7 ;;
smoke) _run_smoke ;;
s1)  _run_s1 ;;
s2)  _run_s2 ;;
s3)  _run_s3 ;;
s4)  _run_s4 ;;
s5)  _run_s5 ;;
s6)  _run_s6 ;;
s7)  _run_s7 ;;
s1f) _run_s1f ;;
s2f) _run_s2f ;;
s2fsafe) _run_s2fsafe ;;
flinkgap) _run_flinkgap ;;
s3f) _run_s3f ;;
s1topup) _run_s1topup ;;
s2topup) _run_s2topup ;;
flinktopup) _run_flinktopup ;;
*)   die "unknown --sweep value: $SWEEP (valid: all s1 s2 s3 s4 s5 s6 s7 s1f s2f s3f s1topup s2topup flinktopup)" ;;
esac

if [[ "$SWEEP" == "smoke" ]]; then
    log "=== smoke sweep done (skipping figure aggregation) ==="
    exit 0
fi

log "=== sweep done — generating figures ==="
uv run python bench/aggregate.py --run-prefix ""

log "=== bench/run.sh complete ==="
