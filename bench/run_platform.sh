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
RAW="${RAW:-0}"                       # 1 = raw pass-through sinks (no H3 aggregation)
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
# ── per-repetition validity gate (a collapsed rep must never be averaged in) ─────
# A rep is INVALID when the sink committed far below the offered rate (transient
# contention on a shared cluster stalls the write path) or the producer could not hand
# off to Kafka. Invalid reps are retried up to MAX_ATTEMPTS; the verdict is recorded in
# the summary's `notes` column so load_platform_results.py can exclude them.
# The floor is ABSOLUTE, not a fraction of the offered rate: at the 100K ceiling the
# pipeline saturates well below the offered rate by design, so a relative floor would
# wrongly discard healthy ceiling reps. Observed separation on bd is clean -- collapsed
# reps land at 0.2-4.8K rows/s, the slowest healthy rep at ~10K. Partial degradation is
# NOT auto-excluded (that would bias the mean); it stays visible via per-cell n and sd.
ABS_FLOOR_RPS="${ABS_FLOOR_RPS:-5000}" # below this the sink clearly stalled, not "slow"
MAX_ATTEMPTS="${MAX_ATTEMPTS:-3}"      # attempts per repetition before giving up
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
sink_start() {  # $1=sink $2=engine $3=log $4=table(optional)
    local sink="$1" eng="$2" log_f="$3" tbl="${4:-}"
    local raw_flag=""; [[ "$RAW" == 1 ]] && raw_flag="--raw"
    SINK_PID=""; FLINK_JOB=""
    if [[ "$eng" == "spark" ]]; then
        rm -rf "/tmp/checkpoints/lakehouse_${sink}"
        nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
            "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
            --conf spark.cores.max=10 \
            engines/spark/lakehouse_sink.py --sink "$sink" --topic "$TOPIC" \
            --trigger-s "$TRIGGER_S" --codec "$CODEC" $raw_flag ${tbl:+--table "$tbl"} > "$log_f" 2>&1 &
        SINK_PID=$!
    else
        local sub
        sub=$("$FLINK_HOME/bin/flink" run -d -py engines/flink/lakehouse_sink.py \
            -pyexec "$PY" -pyclientexec "$PY" \
            -- --sink "$sink" --topic "$TOPIC" --window-s "$WINDOW_S" --codec "$CODEC" $raw_flag ${tbl:+--table "$tbl"} 2>&1 | tee "$log_f")
        FLINK_JOB=$(echo "$sub" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
        log "flink sink job=$FLINK_JOB"
    fi
}

# create the doris raw table (DUPLICATE key, zstd) for raw pass-through ingest, once.
# DDL-parity (2026-07-08): day AUTO PARTITION on derived event_dt + emit_t datetime(3)
# (ms precision, matches the iceberg TIMESTAMP the freshness probe reads).
ensure_doris_raw_table() {
    doris_exec "CREATE TABLE IF NOT EXISTS platform_raw_speed (
        vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL,
        speed double NULL, x double NULL, y double NULL, emit_t datetime(3) NULL
      ) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt)
      AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) ()
      DISTRIBUTED BY HASH(vehicle) BUCKETS 4
      PROPERTIES('replication_num'='1','compression'='ZSTD');" || true
}
sink_stop() {
    [[ -n "$FLINK_JOB" ]] && "$FLINK_HOME/bin/flink" cancel "$FLINK_JOB" 2>/dev/null || true
    [[ -n "$SINK_PID" ]] && kill "$SINK_PID" 2>/dev/null || true
    sleep 4
}

# Bounded single pass (footprint): read ALL of the topic, commit, then finish. Used
# after the producer has already filled Kafka. Blocks until the sink terminates.
#   spark: --once -> startingOffsets=earliest + trigger(availableNow) (reads all, stops)
#   flink: --once -> earliest..latest-offset bounded source; end-of-input emits
#          MAX_WATERMARK so every event-time window closes (the streaming, cancel-based
#          path froze the global watermark on idle partitions -> 0 rows). Run attached
#          (no -d) so the CLI blocks until the bounded job completes.
sink_once() {  # $1=sink $2=engine $3=log
    local sink="$1" eng="$2" log_f="$3"
    if [[ "$eng" == "spark" ]]; then
        rm -rf "/tmp/checkpoints/lakehouse_${sink}_once"
        env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
            "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
            --conf spark.cores.max=10 \
            engines/spark/lakehouse_sink.py --sink "$sink" --topic "$TOPIC" \
            --trigger-s "$TRIGGER_S" --codec "$CODEC" --once > "$log_f" 2>&1
    else
        "$FLINK_HOME/bin/flink" run -py engines/flink/lakehouse_sink.py \
            -pyexec "$PY" -pyclientexec "$PY" \
            -- --sink "$sink" --topic "$TOPIC" --window-s "$WINDOW_S" --codec "$CODEC" --once > "$log_f" 2>&1
    fi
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
        local tbl; [[ "$eng" == flink ]] && tbl="platform_cells_flink" || tbl="platform_cells_spark"
        # REST-catalog drop: deleting only the S3 objects leaves the Gravitino metadata
        # pointer dangling (next append/read -> NotFoundException on the gone metadata.json),
        # so purge the table through the Iceberg REST API; the sink's CREATE-IF-NOT-EXISTS
        # then recreates it cleanly. The boto3 sweep below is best-effort orphan cleanup only
        # (the footprint measurement is listing-free), and is time-bounded so a bloated prefix
        # -- which RustFS cannot list within any sane window -- can never hang the run.
        curl -s -o /dev/null --max-time 120 -X DELETE "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/${tbl}?purgeRequested=true" || true
        "$PY" - "$tbl" <<'PYEOF' || true
import sys, time, boto3
from botocore.client import Config
tbl = sys.argv[1]
s3 = boto3.client("s3", endpoint_url="http://stackie1:9000",
                  aws_access_key_id="rustfsadmin", aws_secret_access_key="1234abcd",
                  config=Config(s3={"addressing_style": "path"},
                                connect_timeout=8, read_timeout=30,
                                retries={"max_attempts": 1}))
pfx = f"lakehouse/iceberg/ufms/{tbl}/"
BUDGET_S = 90                                   # never spend longer than this on cleanup
t0, n = time.time(), 0
try:
    pag = s3.get_paginator("list_objects_v2")
    for pg in pag.paginate(Bucket="stackie", Prefix=pfx, PaginationConfig={"PageSize": 1000}):
        batch = [{"Key": o["Key"]} for o in pg.get("Contents", [])]
        if batch:
            s3.delete_objects(Bucket="stackie", Delete={"Objects": batch}); n += len(batch)
        if time.time() - t0 > BUDGET_S:
            print(f"[reset] budget hit, cleared {n} objects (orphans may remain; harmless)"); break
    else:
        print(f"[reset] cleared {n} objects under {pfx}")
except Exception as e:
    print(f"[reset] sweep bounded/failed after {n} objects: {str(e)[:80]} (harmless)")
PYEOF
    fi
}

# ── helper: parse a single-value CSV column (header + 1 data row) ───────────────
csv_val() { awk -F, -v c="$2" 'NR==1{for(i=1;i<=NF;i++)if($i==c)k=i} NR==2{print $k}' "$1" 2>/dev/null; }

# drop a (fresh, small) iceberg table via the REST catalog -- server-side, no client listing
drop_iceberg_table() {  # $1=table
    curl -s -o /dev/null --max-time 60 -X DELETE \
        "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/${1}?purgeRequested=true" 2>/dev/null || true
}
reset_iceberg_table() { drop_iceberg_table "$1"; }      # ensure a fresh per-run table starts empty

# ── Axis 1: ingest throughput + freshness ───────────────────────────────────────
# rep_verdict <run_dir> <offered_rate> -> "valid" | "INVALID:<reason>"
# Rules are deliberately narrow: only signals that unambiguously mean "this rep did not
# measure the intended steady state". NOTE a `DorisWrite aborted` line in engine.log is NOT
# such a signal -- it also appears in healthy reps when the harness stops the sink.
rep_verdict() {
    local d="$1" rate="$2" s="$d/sampler.csv.summary" rps
    rps=$(csv_val "$s" write_rps)
    [[ -z "$rps" ]] && { echo "INVALID:no_sampler_summary"; return; }
    if awk -v a="$rps" -v b="$ABS_FLOOR_RPS" 'BEGIN{exit (a+0 < b+0) ? 0 : 1}'; then
        echo "INVALID:write_rps_${rps%%.*}_below_floor_${ABS_FLOOR_RPS}"; return
    fi
    # NOTE: a "BufferError: Local: Queue full" in producer.log is NOT used as an invalidity
    # signal -- it appears in plainly healthy reps (13-16K rows/s) as librdkafka's local
    # queue transiently backing up, and using it discarded ~1/3 of good measurements.
    echo "valid"
}

# run_ingest_cell: one repetition, retried until it yields a valid measurement.
run_ingest_cell() {
    local sink="$1" eng="$2" rate="$3" seed="$4" a verdict d
    for a in $(seq 1 "$MAX_ATTEMPTS"); do
        _ingest_attempt "$sink" "$eng" "$rate" "$seed" "$a"
        d="$LAST_RUN_DIR"
        [[ $DRY_RUN -eq 1 ]] && return 0
        verdict=$(rep_verdict "$d" "$rate")
        # stamp the verdict into the row the loader reads
        sed -i "1s/\$/,notes/; 2s/\$/,${verdict}/" "$d/summary.csv" 2>/dev/null || true
        if [[ "$verdict" == valid ]]; then
            log "rep valid (attempt $a/$MAX_ATTEMPTS) -> $(basename "$d")"; return 0
        fi
        log "rep $verdict (attempt $a/$MAX_ATTEMPTS) -> $(basename "$d")$([[ $a -lt $MAX_ATTEMPTS ]] && echo '; retrying')"
    done
    log "WARN cell exhausted $MAX_ATTEMPTS attempts without a valid rep: $sink/$eng/${rate}rps/s${seed}"
    return 0
}

LAST_RUN_DIR=""
_ingest_attempt() {
    local sink="$1" eng="$2" rate="$3" seed="$4" attempt="${5:-1}"
    local ts; ts=$(date '+%Y%m%d_%H%M%S')
    local run_id="${RUN_TAG}_${sink}_${eng}_${rate}rps_${CODEC}_s${seed}_${ts}"
    local d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    LAST_RUN_DIR="$d"
    local arch; arch=$(arch_of "$sink")
    log "=== INGEST $run_id (arch=$arch rate=$rate attempt=$attempt) ==="
    [[ $DRY_RUN -eq 1 ]] && { log "(dry-run) skip"; return; }

    # per-sink target table. Iceberg: FRESH per-run table (the shared platform_cells{,_flink}
    # are bloated); doris keeps platform_cells_speed (agg) or platform_raw_speed (raw). RAW=1
    # switches both to raw pass-through tables.
    local tbl="" freshtbl=""
    if [[ "$sink" == "iceberg" ]]; then
        if [[ "$RAW" == 1 ]]; then tbl="platform_raw_ax1_${eng}_${rate}_s${seed}"
        else tbl="platform_cells_ax1_${eng}_${rate}_s${seed}"; fi
        reset_iceberg_table "$tbl"; freshtbl="$tbl"
    elif [[ "$RAW" == 1 ]]; then
        tbl="platform_raw_speed"; ensure_doris_raw_table; doris_exec "TRUNCATE TABLE platform_raw_speed;" || true
    fi

    ensure_services "$eng"
    kafka_wipe
    sink_start "$sink" "$eng" "$d/engine.log" "$tbl"
    log "warm-up ${WARM_UP_S}s"; sleep "$WARM_UP_S"
    producer_start "$rate" "$d/producer.log"

    local grp=""; [[ "$eng" == flink ]] && grp="lakehouse-flink"
    nohup "$PY" bench/platform_sampler.py --sink "$sink" --engine "$eng" \
        ${tbl:+--table "$tbl"} \
        ${grp:+--group "$grp"} --duration "$STEADY_STATE_S" --out "$d/sampler.csv" \
        > "$d/sampler.log" 2>&1 &
    local sp=$!
    nohup "$PY" bench/freshness_probe.py --sink "$sink" --engine "$eng" \
        ${tbl:+--table "$tbl"} \
        --duration "$STEADY_STATE_S" --out "$d/fresh.csv" > "$d/fresh.log" 2>&1 &
    local fp=$!
    wait "$sp" "$fp" 2>/dev/null || true

    producer_stop
    sink_stop
    [[ -n "$freshtbl" ]] && drop_iceberg_table "$freshtbl"   # keep the catalog tidy; data is already summarised

    # merge sampler + freshness summaries into one per-run row
    local s="$d/sampler.csv.summary" f="$d/fresh.csv.summary"
    {
        echo "run_id,arch,sink,engine,codec,rate_rps,slice,phase,seed,commit_hash,write_rps,lag_records,peak_lag_records,freshness_p50_ms,freshness_p95_ms,freshness_p99_ms"
        echo "${run_id},${arch},${sink},${eng},${CODEC},${rate},${SLICE},ingest,${seed},${COMMIT},$(csv_val "$s" write_rps),$(csv_val "$s" lag_records),$(csv_val "$s" peak_lag_records),$(csv_val "$f" freshness_p50_ms),$(csv_val "$f" freshness_p95_ms),$(csv_val "$f" freshness_p99_ms)"
    } > "$d/summary.csv"
    log "ingest done -> $d/summary.csv"
}

# measure one sink's footprint into $3 (CSV). iceberg -> Iceberg metadata tables via
# Spark (authoritative, location/catalog-agnostic; boto3 prefix-summing was unreliable
# against the REST catalog + RustFS). doris -> SHOW DATA via storage_footprint.py.
measure_footprint() {  # $1=sink $2=engine $3=out_csv $4=log
    local sink="$1" eng="$2" out="$3" log_f="$4"
    if [[ "$sink" == "iceberg" ]]; then
        spark_up   # Iceberg metadata-table read is Spark-only (needed on the flink leg too)
        env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
            "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 --conf spark.cores.max=4 \
            bench/iceberg_footprint.py --engine "$eng" --codec "$CODEC" --out "$out" >> "$log_f" 2>&1 || true
    else
        "$PY" bench/storage_footprint.py --sink "$sink" --engine "$eng" --codec "$CODEC" \
            --out "$out" >> "$log_f" 2>&1 || true
    fi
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
    # fill Kafka first, then a bounded sink pass reads it all and commits. Deterministic,
    # and it sidesteps the streaming watermark stall that left empty Flink commits.
    producer_once 10000 "$d/producer.log"        # one bounded pass of the slice
    log "bounded sink pass (read all -> commit -> finish)"
    sink_once "$sink" "$eng" "$d/engine.log"

    # raw measurement: the table as the bounded pass left it (one commit per micro-batch /
    # checkpoint -> many small files + per-commit manifests + accumulating metadata.json).
    measure_footprint "$sink" "$eng" "$d/footprint_raw.csv" "$d/footprint.log"

    # maintained measurement: apply standard Iceberg maintenance (compact + rewrite_manifests
    # + expire_snapshots), then re-measure. Doris compacts internally and has no table-format
    # metadata, so maintained == raw for the warehouse leg.
    if [[ "$sink" == "iceberg" ]]; then
        spark_up   # maintenance procedures are Spark-only; ensure Spark is up even on the flink leg
        log "maintaining iceberg table (rewrite_data_files + rewrite_manifests + expire_snapshots)"
        env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
            "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
            --conf spark.cores.max=10 \
            bench/iceberg_maintain.py --engine "$eng" > "$d/maintain.log" 2>&1 || true
        measure_footprint "$sink" "$eng" "$d/footprint_maintained.csv" "$d/footprint.log"
    else
        cp "$d/footprint_raw.csv" "$d/footprint_maintained.csv"
    fi

    # merge raw + maintained into one per-run summary row (loader maps by column name)
    local rows bpr fg_r cr_r mo_r sn_r fg_m cr_m mo_m sn_m
    rows=$(csv_val "$d/footprint_raw.csv" rows_ingested)
    bpr=$(csv_val "$d/footprint_raw.csv" bytes_per_row)
    fg_r=$(csv_val "$d/footprint_raw.csv" footprint_gib)
    cr_r=$(csv_val "$d/footprint_raw.csv" compression_ratio)
    mo_r=$(csv_val "$d/footprint_raw.csv" meta_overhead_pct)
    sn_r=$(csv_val "$d/footprint_raw.csv" snapshots)
    fg_m=$(csv_val "$d/footprint_maintained.csv" footprint_gib)
    cr_m=$(csv_val "$d/footprint_maintained.csv" compression_ratio)
    mo_m=$(csv_val "$d/footprint_maintained.csv" meta_overhead_pct)
    sn_m=$(csv_val "$d/footprint_maintained.csv" snapshots)
    {
        echo "run_id,arch,sink,engine,codec,slice,phase,commit_hash,rows_ingested,bytes_per_row,footprint_gib,compression_ratio,meta_overhead_pct,snapshots,footprint_gib_maintained,compression_ratio_maintained,meta_overhead_pct_maintained,snapshots_maintained"
        echo "${run_id},${arch},${sink},${eng},${CODEC},${SLICE},footprint,${COMMIT},${rows},${bpr},${fg_r},${cr_r},${mo_r},${sn_r},${fg_m},${cr_m},${mo_m},${sn_m}"
    } > "$d/summary.csv"
    log "footprint done (raw snaps=${sn_r} -> maintained snaps=${sn_m}) -> $d/summary.csv"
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
