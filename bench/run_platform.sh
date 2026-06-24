#!/usr/bin/env bash
# Platform benchmark orchestrator -- Lambda vs Lakehouse (docs/platform_benchmark_plan.md).
# Drives the parameterised sink jobs engines/{spark,flink}/lakehouse_sink.py --sink
# {doris|iceberg} symmetrically for BOTH architectures and measures:
#   phase ingest    Axis 1   write_rps + consumer lag (platform_sampler.py) + freshness
#                            (freshness_probe.py)
#   phase footprint Axis 3   storage_footprint.py after a clean fixed-slice ingest
#   phase query     Axis 2   query_latency.py cold (sink idle) and under-write (sink live)
# Per-run CSVs land in results/platform/<run_id>/; load_platform_results.py loads them
# into ufms.platform_results; viz_platform.py draws the figures.
#
# Service isolation mirrors bench/run.sh (only the engine under test is up). The OLD
# topk harness (run.sh / run_fault_recovery.sh) is untouched; Axis 4a lives in the
# sibling bench/run_platform_fault.sh.
#
# Usage (run on stackie1, after cluster/bringup.sh start {lambda|lakehouse} + smoke):
#   bash bench/run_platform.sh                         # phase=ingest, full matrix
#   PHASE=footprint SINKS="doris iceberg" bash bench/run_platform.sh
#   PHASE=query ENGINES=spark bash bench/run_platform.sh
#   SINKS=iceberg ENGINES=flink RATES="10000" REPS=1 bash bench/run_platform.sh --dry-run
set -uo pipefail
cd "$(dirname "$0")/.."

export FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$FLINK_HOME/bin:/opt/kafka/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BS="${KAFKA_BOOTSTRAP:-stackie1:9092}"

# ── knobs ──────────────────────────────────────────────────────────────────────
SINKS="${SINKS:-doris iceberg}"
ENGINES="${ENGINES:-spark flink}"
RATES="${RATES:-3000 10000 20000}"
CODEC="${CODEC:-zstd}"
SLICE="${SLICE:-medium}"
TOPIC="${TOPIC:-ufms.telemetry}"
REPS="${REPS:-3}"
RUN_TAG="${RUN_TAG:-plat}"
WARM_UP_S="${WARM_UP_S:-60}"
STEADY_STATE_S="${STEADY_STATE_S:-300}"
TRIGGER_S="${TRIGGER_S:-10}"          # spark micro-batch trigger
WINDOW_S="${WINDOW_S:-30}"            # flink tumbling window (commit cadence)
DRAIN_TIMEOUT_S="${DRAIN_TIMEOUT_S:-180}"
PHASE="${PHASE:-ingest}"
DRY_RUN=0
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN=1
[[ "${1:-}" == "--phase" ]] && { PHASE="${2:-ingest}"; }

OUT_ROOT="results/platform"; mkdir -p "$OUT_ROOT"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
log() { echo "[platform] $(date '+%H:%M:%S') $*"; }
arch_of() { [[ "$1" == "doris" ]] && echo lambda || echo lakehouse; }

# ── service isolation (copied from bench/run.sh; topk harness untouched) ─────────
spark_is_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1; }
flink_is_up() { pgrep -f 'StandaloneSessionClusterEntrypoint' >/dev/null 2>&1; }
spark_up() {
    spark_is_up && return 0
    log "[svc] starting Spark"; "$SPARK_HOME/sbin/start-master.sh" >/dev/null 2>&1 || true
    "$SPARK_HOME/sbin/start-workers.sh" >/dev/null 2>&1 || true
    local i; for i in $(seq 1 20); do spark_is_up && break; sleep 2; done; sleep 5
}
spark_down() {
    spark_is_up || return 0
    log "[svc] stopping Spark"; "$SPARK_HOME/sbin/stop-workers.sh" >/dev/null 2>&1 || true
    "$SPARK_HOME/sbin/stop-master.sh" >/dev/null 2>&1 || true
    for h in stackie1 stackie2 stackie3; do
        ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[d]eploy.master.Master'; pkill -9 -f '[d]eploy.worker.Worker'" 2>/dev/null || true
    done; sleep 3
}
flink_up() {
    if ! flink_is_up; then
        log "[svc] starting Flink"; "$FLINK_HOME/bin/start-cluster.sh" >/dev/null 2>&1 || true
        local i; for i in $(seq 1 20); do flink_is_up && break; sleep 2; done
    fi
    local need=4 i tot   # lakehouse_sink.py uses parallelism.default=4
    for i in $(seq 1 40); do
        tot=$(curl -s --max-time 4 http://localhost:8081/overview 2>/dev/null | grep -oE '"slots-total":[0-9]+' | grep -oE '[0-9]+$')
        [[ "${tot:-0}" -ge "$need" ]] && { log "[svc] flink ready: ${tot} slots"; return 0; }
        sleep 3
    done
    log "[svc] WARN flink slots <${need} (got ${tot:-0})"
}
flink_down() {
    flink_is_up || return 0
    log "[svc] stopping Flink"; "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true
    for h in stackie1 stackie2 stackie3; do
        ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[S]tandaloneSessionClusterEntrypoint'; pkill -9 -f '[T]askManagerRunner'" 2>/dev/null || true
    done; sleep 3
}
ensure_services() {
    case "$1" in
        spark) flink_down; spark_up ;;
        flink) spark_down; flink_up ;;
    esac
}

# ── Kafka wipe (simplified from run.sh: retention.ms=1 until earliest==end) ──────
kafka_wipe() {
    log "wiping Kafka topic $TOPIC"
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics \
        --entity-name "$TOPIC" --add-config 'retention.ms=1,segment.ms=1' 2>/dev/null || true
    local t0; t0=$(date +%s)
    until {
        "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -1 2>/dev/null > /tmp/_pend.txt || true
        "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -2 2>/dev/null > /tmp/_pearly.txt || true
        diff /tmp/_pend.txt /tmp/_pearly.txt >/dev/null 2>&1
    }; do
        sleep 3; (( $(date +%s) - t0 > 90 )) && break
    done
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics \
        --entity-name "$TOPIC" --delete-config 'retention.ms,segment.ms' 2>/dev/null || true
}

# ── sink job start / stop ────────────────────────────────────────────────────────
SINK_PID=""; FLINK_JOB=""
sink_start() {  # $1=sink $2=engine
    local sink="$1" eng="$2" log_f="$3"
    SINK_PID=""; FLINK_JOB=""
    if [[ "$eng" == "spark" ]]; then
        rm -rf "/tmp/checkpoints/lakehouse_${sink}"
        nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
            "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
            --conf spark.cores.max=10 \
            engines/spark/lakehouse_sink.py --sink "$sink" --topic "$TOPIC" \
            --trigger-s "$TRIGGER_S" > "$log_f" 2>&1 &
        SINK_PID=$!
    else
        local sub
        sub=$("$FLINK_HOME/bin/flink" run -d -py engines/flink/lakehouse_sink.py \
            -pyexec "$PY" -pyclientexec "$PY" \
            -- --sink "$sink" --topic "$TOPIC" --window-s "$WINDOW_S" 2>&1 | tee "$log_f")
        FLINK_JOB=$(echo "$sub" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
        log "flink sink job=$FLINK_JOB"
    fi
}
sink_stop() {
    [[ -n "$FLINK_JOB" ]] && "$FLINK_HOME/bin/flink" cancel "$FLINK_JOB" 2>/dev/null || true
    [[ -n "$SINK_PID" ]] && kill "$SINK_PID" 2>/dev/null || true
    sleep 4
}

# ── producer loop (PRODUCER_REALTIME=1 so emit_t = wall-clock for freshness) ─────
PROD_WRAP=""
producer_start() {  # $1=rate $2=log
    nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py \
        --csv-dir 'data/${SLICE}' --rate-rps $1 --topic '$TOPIC'; done" > "$2" 2>&1 &
    PROD_WRAP=$!
}
producer_once() {  # one bounded pass (footprint): $1=rate $2=log
    PRODUCER_REALTIME=1 "$PY" engines/producer/producer.py \
        --csv-dir "data/${SLICE}" --rate-rps "$1" --topic "$TOPIC" > "$2" 2>&1 || true
}
producer_stop() {
    [[ -n "$PROD_WRAP" ]] && { kill "$PROD_WRAP" 2>/dev/null || true; pkill -P "$PROD_WRAP" 2>/dev/null || true; }
    pkill -f "engines/producer/producer.py --csv-dir data/${SLICE}" 2>/dev/null || true
    PROD_WRAP=""
}

doris_exec() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e "$1" 2>/dev/null; }

reset_sink() {  # $1=sink $2=engine  (clean table for a footprint measurement)
    local sink="$1" eng="$2"
    if [[ "$sink" == "doris" ]]; then
        doris_exec "TRUNCATE TABLE platform_cells_speed;" || true
    else
        local tbl; [[ "$eng" == flink ]] && tbl="platform_cells_flink" || tbl="platform_cells"
        # REST-catalog drop: deleting only the S3 objects leaves the Gravitino metadata
        # pointer dangling (next append/read -> NotFoundException on the gone metadata.json),
        # so purge the table through the Iceberg REST API; the sink's CREATE-IF-NOT-EXISTS
        # then recreates it cleanly. The boto3 sweep below clears any orphaned data files.
        curl -s -o /dev/null -X DELETE "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/${tbl}?purgeRequested=true" || true
        "$PY" - "$tbl" <<'PYEOF' || true
import sys, boto3
from botocore.client import Config
tbl = sys.argv[1]
s3 = boto3.client("s3", endpoint_url="http://stackie1:9000",
                  aws_access_key_id="stackie", aws_secret_access_key="Stackie@DATN253",
                  config=Config(s3={"addressing_style": "path"}))
pfx = f"lakehouse/iceberg/ufms/{tbl}/"
pag = s3.get_paginator("list_objects_v2")
keys = [o["Key"] for pg in pag.paginate(Bucket="stackie", Prefix=pfx) for o in pg.get("Contents", [])]
for i in range(0, len(keys), 1000):
    batch = [{"Key": k} for k in keys[i:i+1000]]
    if batch:
        s3.delete_objects(Bucket="stackie", Delete={"Objects": batch})
print(f"[reset] cleared {len(keys)} objects under {pfx}")
PYEOF
    fi
}

# ── helper: parse a single-value CSV column (header + 1 data row) ───────────────
csv_val() { awk -F, -v c="$2" 'NR==1{for(i=1;i<=NF;i++)if($i==c)k=i} NR==2{print $k}' "$1" 2>/dev/null; }

# ── Axis 1: ingest throughput + freshness ───────────────────────────────────────
run_ingest_cell() {
    local sink="$1" eng="$2" rate="$3" seed="$4"
    local ts; ts=$(date '+%Y%m%d_%H%M%S')
    local run_id="${RUN_TAG}_${sink}_${eng}_${rate}rps_${CODEC}_s${seed}_${ts}"
    local d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    local arch; arch=$(arch_of "$sink")
    log "=== INGEST $run_id (arch=$arch rate=$rate) ==="
    [[ $DRY_RUN -eq 1 ]] && { log "(dry-run) skip"; return; }

    ensure_services "$eng"
    kafka_wipe
    sink_start "$sink" "$eng" "$d/engine.log"
    log "warm-up ${WARM_UP_S}s"; sleep "$WARM_UP_S"
    producer_start "$rate" "$d/producer.log"

    local grp=""; [[ "$eng" == flink ]] && grp="lakehouse-flink"
    nohup "$PY" bench/platform_sampler.py --sink "$sink" --engine "$eng" \
        ${grp:+--group "$grp"} --duration "$STEADY_STATE_S" --out "$d/sampler.csv" \
        > "$d/sampler.log" 2>&1 &
    local sp=$!
    nohup "$PY" bench/freshness_probe.py --sink "$sink" --engine "$eng" \
        --duration "$STEADY_STATE_S" --out "$d/fresh.csv" > "$d/fresh.log" 2>&1 &
    local fp=$!
    wait "$sp" "$fp" 2>/dev/null || true

    producer_stop
    sink_stop

    # merge sampler + freshness summaries into one per-run row
    local s="$d/sampler.csv.summary" f="$d/fresh.csv.summary"
    {
        echo "run_id,arch,sink,engine,codec,rate_rps,slice,phase,seed,commit_hash,write_rps,lag_records,peak_lag_records,freshness_p50_ms,freshness_p95_ms,freshness_p99_ms"
        echo "${run_id},${arch},${sink},${eng},${CODEC},${rate},${SLICE},ingest,${seed},${COMMIT},$(csv_val "$s" write_rps),$(csv_val "$s" lag_records),$(csv_val "$s" peak_lag_records),$(csv_val "$f" freshness_p50_ms),$(csv_val "$f" freshness_p95_ms),$(csv_val "$f" freshness_p99_ms)"
    } > "$d/summary.csv"
    log "ingest done -> $d/summary.csv"
}

# ── Axis 3: storage footprint (clean fixed-slice ingest, then measure) ──────────
run_footprint_cell() {
    local sink="$1" eng="$2"
    local ts; ts=$(date '+%Y%m%d_%H%M%S')
    local run_id="${RUN_TAG}_${sink}_${eng}_footprint_${CODEC}_${ts}"
    local d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    local arch; arch=$(arch_of "$sink")
    log "=== FOOTPRINT $run_id (slice=$SLICE) ==="
    [[ $DRY_RUN -eq 1 ]] && { log "(dry-run) skip"; return; }

    ensure_services "$eng"
    reset_sink "$sink" "$eng"
    kafka_wipe
    sink_start "$sink" "$eng" "$d/engine.log"
    sleep 10
    producer_once 10000 "$d/producer.log"        # one bounded pass of the slice
    log "draining ${DRAIN_TIMEOUT_S}s for final commit"; sleep "$DRAIN_TIMEOUT_S"
    sink_stop

    "$PY" bench/storage_footprint.py --sink "$sink" --engine "$eng" --codec "$CODEC" \
        --out "$d/footprint.csv" > "$d/footprint.log" 2>&1 || true
    # tag with run-level dims for the loader
    {
        echo "run_id,arch,sink,engine,codec,slice,phase,commit_hash,$(head -1 "$d/footprint.csv" | cut -d, -f4-)"
        echo "${run_id},${arch},${sink},${eng},${CODEC},${SLICE},footprint,${COMMIT},$(tail -1 "$d/footprint.csv" | cut -d, -f4-)"
    } > "$d/summary.csv"
    log "footprint done -> $d/summary.csv"
}

# ── Axis 2: query latency (cold = sink idle, under-write = sink live) ───────────
run_query_cell() {
    local sink="$1" eng="$2"
    local ts; ts=$(date '+%Y%m%d_%H%M%S')
    local run_id="${RUN_TAG}_${sink}_${eng}_query_${ts}"
    local d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    local arch; arch=$(arch_of "$sink")
    log "=== QUERY $run_id ==="
    [[ $DRY_RUN -eq 1 ]] && { log "(dry-run) skip"; return; }

    # query runner: doris via pymysql; iceberg via Spark SQL (needs Spark up).
    local qcmd
    if [[ "$sink" == "doris" ]]; then
        qcmd=("$PY" bench/query_latency.py --sink doris)
    else
        spark_up   # bring Spark up to read the Iceberg catalog
        # cap reader cores so the under-write reader coexists with the capped Spark
        # sink (10) on the 21-core cluster instead of starving for executors (deadlock).
        qcmd=(env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
              "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
              --conf spark.cores.max=8 \
              bench/query_latency.py --sink iceberg --engine "$eng")
    fi

    # cold: no concurrent ingest
    "${qcmd[@]}" --mode cold --reps 10 --out "$d/q_cold.csv" > "$d/q_cold.log" 2>&1 || true

    # under-write: ingest live during the queries
    ensure_services "$eng"
    [[ "$sink" == iceberg ]] && spark_up    # keep Spark for the reader alongside the engine
    kafka_wipe
    sink_start "$sink" "$eng" "$d/engine.log"
    sleep "$WARM_UP_S"
    producer_start 10000 "$d/producer.log"
    "${qcmd[@]}" --mode under-write --reps 10 --out "$d/q_uw.csv" > "$d/q_uw.log" 2>&1 || true
    producer_stop; sink_stop

    # one row per query_id with cold + under-write + delta
    {
        echo "run_id,arch,sink,engine,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
        for q in Q1 Q2 Q3; do
            local c uw
            c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$d/q_cold.csv")
            uw=$(awk -F, -v q="$q" '$1==q{print $7}' "$d/q_uw.csv")
            local cmean; cmean=$(echo "$c" | cut -d, -f4)
            local delta=""
            [[ -n "$uw" && -n "$cmean" && "$uw" != NA && "$cmean" != NA ]] && \
                delta=$(awk -v a="$uw" -v b="$cmean" 'BEGIN{printf "%.1f", a-b}')
            echo "${run_id},${arch},${sink},${eng},query,${COMMIT},${q},${c},${delta}"
        done
    } > "$d/summary.csv"
    log "query done -> $d/summary.csv"
}

# ── main matrix ──────────────────────────────────────────────────────────────────
log "phase=$PHASE sinks=[$SINKS] engines=[$ENGINES] rates=[$RATES] codec=$CODEC reps=$REPS tag=$RUN_TAG"
for sink in $SINKS; do
  for eng in $ENGINES; do
    case "$PHASE" in
      ingest)
        for rate in $RATES; do
          for s in $(seq 1 "$REPS"); do run_ingest_cell "$sink" "$eng" "$rate" "$s"; done
        done ;;
      footprint) run_footprint_cell "$sink" "$eng" ;;
      query)     run_query_cell "$sink" "$eng" ;;
      all)
        for rate in $RATES; do
          for s in $(seq 1 "$REPS"); do run_ingest_cell "$sink" "$eng" "$rate" "$s"; done
        done
        run_footprint_cell "$sink" "$eng"
        run_query_cell "$sink" "$eng" ;;
      *) log "unknown PHASE=$PHASE"; exit 1 ;;
    esac
  done
done
log "=== platform $PHASE sweep done. Load with: uv run python bench/load_platform_results.py ==="
