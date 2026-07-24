#!/usr/bin/env bash
# Platform resilience wrapper -- Axis 4a of docs/platform_benchmark_plan.md.
# Drives the platform sink jobs (engines/{spark,flink}/lakehouse_sink.py --sink
# {doris|iceberg}), injects a fault mid-stream at a sustained rate, and measures how
# the sink recovers via bench/platform_sampler.py (recovery_s, tput_drop_pct,
# peak_lag_records) + bench/net_probe.py (transport p50/p95/p99 under netem).
#
# This is a NEW standalone wrapper: the topk-based bench/run_fault_recovery.sh and
# bench/run_net_latency.sh are left untouched.
#
# Faults (FAULT env or arg):
#   worker-kill  kill a Spark worker on $FAULT_NODE         (engine=spark)
#   tm-kill      kill a Flink TaskManager on $FAULT_NODE    (engine=flink)
#   broker-kill  kill the Kafka broker on $FAULT_NODE, then heal
#   netem        apply tc/netem delay+loss on $NET_NODES via bench/net_emulate.sh
#
# Usage (drive from stackie1 so the control path is intra-cluster):
#   SINK=doris ENGINE=spark FAULT=worker-kill bash bench/run_platform_fault.sh
#   SINK=iceberg ENGINE=flink FAULT=tm-kill   bash bench/run_platform_fault.sh
#   FAULT=netem DELAY=100 LOSS=0              bash bench/run_platform_fault.sh
#
# Raw shape (Axis 4a re-scope, docs/platform_benchmark_plan.md): RAW=1 runs the raw
# pass-through sink and adds delivery correctness -- a bounded PASSES-pass producer feeds
# bench/raw_recovery_check.py, which reconciles committed rows vs expected
# (missing_rows / duplicate_rows / exactly_once). Pass RUN_TAG=rawplat so the loader tags
# dataset=raw. Correctness is cleanest for worker-kill/netem (sink-side); broker-kill can
# add producer-side resend duplicates, disclosed in the plan.
#   RAW=1 RUN_TAG=rawplat SINK=iceberg FAULT=worker-kill PASSES=6 bash bench/run_platform_fault.sh
#   RAW=1 RUN_TAG=rawplat SINK=doris   FAULT=worker-kill          bash bench/run_platform_fault.sh
set -uo pipefail
cd "$(dirname "$0")/.."

export FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$FLINK_HOME/bin:/opt/kafka/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
BS="${KAFKA_BOOTSTRAP:-stackie1:9092}"

SINK="${SINK:-doris}"
ENGINE="${ENGINE:-spark}"
RATE="${RATE:-20000}"
CODEC="${CODEC:-zstd}"
SLICE="${SLICE:-medium}"
TOPIC="${TOPIC:-ufms.telemetry}"
FAULT="${1:-${FAULT:-worker-kill}}"
RUN_TAG="${RUN_TAG:-plat}"
WARM_UP_S="${WARM_UP_S:-60}"
PRE_FAULT_S="${PRE_FAULT_S:-60}"      # baseline window before injection
POST_FAULT_S="${POST_FAULT_S:-180}"   # observation window after injection
TRIGGER_S="${TRIGGER_S:-10}"
WINDOW_S="${WINDOW_S:-30}"
FAULT_NODE="${FAULT_NODE:-stackie2}"
NET_NODES="${NET_NODES:-stackie2 stackie3}"
DELAY="${DELAY:-100}"; LOSS="${LOSS:-0}"

OUT_ROOT="results/platform"; mkdir -p "$OUT_ROOT"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
TS=$(date '+%Y%m%d_%H%M%S')
RUN_ID="${RUN_TAG}_${SINK}_${ENGINE}_${FAULT}_${TS}"
D="$OUT_ROOT/$RUN_ID"; mkdir -p "$D"
ARCH=$([[ "$SINK" == doris ]] && echo lambda || echo lakehouse)
log() { echo "[fault] $(date '+%H:%M:%S') $*"; }

# ── service isolation (copied from run.sh) ──────────────────────────────────────
spark_is_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1; }
flink_is_up() { pgrep -f 'StandaloneSessionClusterEntrypoint' >/dev/null 2>&1; }
spark_up() { spark_is_up && return 0; "$SPARK_HOME/sbin/start-master.sh" >/dev/null 2>&1 || true; "$SPARK_HOME/sbin/start-workers.sh" >/dev/null 2>&1 || true; local i; for i in $(seq 1 20); do spark_is_up && break; sleep 2; done; sleep 5; }
spark_down() { spark_is_up || return 0; "$SPARK_HOME/sbin/stop-workers.sh" >/dev/null 2>&1 || true; "$SPARK_HOME/sbin/stop-master.sh" >/dev/null 2>&1 || true; for h in stackie1 stackie2 stackie3; do ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[d]eploy.master.Master'; pkill -9 -f '[d]eploy.worker.Worker'" 2>/dev/null || true; done; sleep 3; }
flink_up() { flink_is_up || { "$FLINK_HOME/bin/start-cluster.sh" >/dev/null 2>&1 || true; local i; for i in $(seq 1 20); do flink_is_up && break; sleep 2; done; }; local t; for i in $(seq 1 40); do t=$(curl -s --max-time 4 http://localhost:8081/overview 2>/dev/null | grep -oE '"slots-total":[0-9]+' | grep -oE '[0-9]+$'); [[ "${t:-0}" -ge 4 ]] && return 0; sleep 3; done; }
flink_down() { flink_is_up || return 0; "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true; for h in stackie1 stackie2 stackie3; do ssh -o ConnectTimeout=5 "$h" "pkill -9 -f '[S]tandaloneSessionClusterEntrypoint'; pkill -9 -f '[T]askManagerRunner'" 2>/dev/null || true; done; sleep 3; }
ensure_services() { case "$1" in spark) flink_down; spark_up ;; flink) spark_down; flink_up ;; esac; }

kafka_wipe() {
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics --entity-name "$TOPIC" --add-config 'retention.ms=1,segment.ms=1' 2>/dev/null || true
    local t0; t0=$(date +%s)
    until { "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -1 2>/dev/null > /tmp/_fe.txt || true; "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -2 2>/dev/null > /tmp/_fb.txt || true; diff /tmp/_fe.txt /tmp/_fb.txt >/dev/null 2>&1; }; do sleep 3; (( $(date +%s) - t0 > 90 )) && break; done
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics --entity-name "$TOPIC" --delete-config 'retention.ms,segment.ms' 2>/dev/null || true
}

RAW="${RAW:-0}"                       # 1 = raw pass-through sink (no aggregation)
RAW_FLAG=""; [[ "$RAW" == 1 ]] && RAW_FLAG="--raw"
# sampler/table target for raw: iceberg platform_raw / doris platform_raw_speed
SAMP_TBL=""; if [[ "$RAW" == 1 ]]; then [[ "$SINK" == iceberg ]] && SAMP_TBL="platform_raw" || SAMP_TBL="platform_raw_speed"; fi
# raw-shape delivery correctness (Axis 4a): bounded K-pass producer + reconcile committed
# vs expected via bench/raw_recovery_check.py. On for raw runs; N/A to the aggregated shape.
# NOTE: pass RUN_TAG=rawplat for raw runs so load_platform_results tags dataset=raw.
PASSES="${PASSES:-6}"                             # full producer passes for the correctness run
CHECK_CORRECTNESS="${CHECK_CORRECTNESS:-$RAW}"    # 1 = reconcile committed vs expected (raw only)
DRAIN_TIMEOUT="${DRAIN_TIMEOUT:-180}"
GRP=$([[ "$ENGINE" == flink ]] && echo "lakehouse-flink" || echo "")  # kafka group (flink only)
STABLE=$(( TRIGGER_S / 2 + 4 ))                   # flat-count reads to call drained (> commit cadence)
CHK="$D/correctness.csv"
doris_exec() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e "$1" 2>/dev/null; }
ensure_doris_raw_table() { doris_exec "CREATE TABLE IF NOT EXISTS platform_raw_speed (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL, emit_t datetime(3) NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='ZSTD');" || true; }

SINK_PID=""; FLINK_JOB=""
sink_start() {
    [[ "$RAW" == 1 && "$SINK" == doris ]] && { ensure_doris_raw_table; doris_exec "TRUNCATE TABLE platform_raw_speed;" || true; }
    # iceberg raw: drop the table per cell so snapshot metadata never accumulates across
    # cells/runs (a bloated platform_raw makes every catalog GET time out at 10M). The sink
    # recreates it fresh via CREATE TABLE IF NOT EXISTS.
    [[ "$RAW" == 1 && "$SINK" == iceberg ]] && { curl -s -o /dev/null --max-time 90 -X DELETE "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/platform_raw?purgeRequested=false" 2>/dev/null || true; }
    if [[ "$ENGINE" == spark ]]; then
        rm -rf "/tmp/checkpoints/lakehouse_${SINK}"
        nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 ${SINK_SPARK_CONF:-} engines/spark/lakehouse_sink.py --sink "$SINK" --topic "$TOPIC" --trigger-s "$TRIGGER_S" --codec "$CODEC" $RAW_FLAG > "$D/engine.log" 2>&1 &
        SINK_PID=$!
    else
        local sub; sub=$("$FLINK_HOME/bin/flink" run -d -py engines/flink/lakehouse_sink.py -pyexec "$PY" -pyclientexec "$PY" -- --sink "$SINK" --topic "$TOPIC" --window-s "$WINDOW_S" --codec "$CODEC" $RAW_FLAG 2>&1 | tee "$D/engine.log")
        FLINK_JOB=$(echo "$sub" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
    fi
}
sink_stop() { [[ -n "$FLINK_JOB" ]] && "$FLINK_HOME/bin/flink" cancel "$FLINK_JOB" 2>/dev/null || true; [[ -n "$SINK_PID" ]] && kill "$SINK_PID" 2>/dev/null || true; sleep 4; }

PROD_WRAP=""
producer_start() { nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --csv-dir 'data/${SLICE}' --rate-rps $RATE --topic '$TOPIC'; done" > "$D/producer.log" 2>&1 & PROD_WRAP=$!; }
# bounded K-pass producer: exactly $PASSES full passes of the slice, then exits, so the
# correctness checker can reconcile committed rows against $PASSES * rows_per_pass.
producer_passes() { nohup bash -c "for i in \$(seq $PASSES); do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --csv-dir 'data/${SLICE}' --rate-rps $RATE --topic '$TOPIC'; done" > "$D/producer.log" 2>&1 & PROD_WRAP=$!; }
producer_stop() { [[ -n "$PROD_WRAP" ]] && { kill "$PROD_WRAP" 2>/dev/null || true; pkill -P "$PROD_WRAP" 2>/dev/null || true; }; pkill -f "engines/producer/producer.py --csv-dir data/${SLICE}" 2>/dev/null || true; }

# committed-row count via the sampler's sink-native counter (no Spark); used for the
# pre-producer baseline. Same counter bench/raw_recovery_check.py reconciles against.
count_committed() {
    "$PY" - "$SINK" "$ENGINE" "${SAMP_TBL:-}" <<'PY'
import sys
sys.path.insert(0, "bench"); sys.path.insert(0, ".")
from platform_sampler import counter_for
sink, engine, table = sys.argv[1], sys.argv[2], sys.argv[3]
if not table:
    table = "platform_raw_speed" if sink == "doris" else "platform_raw"
print(counter_for(sink, engine, table)())
PY
}

# ── fault inject / heal (overridable for site-specific service management) ───────
FAULT_KILL_CMD="${FAULT_KILL_CMD:-}"; FAULT_HEAL_CMD="${FAULT_HEAL_CMD:-}"
net_clear_all() { for n in $NET_NODES; do bash bench/net_emulate.sh clear "$n" >>"$D/net.log" 2>&1 || true; done; }
trap 'net_clear_all' EXIT INT TERM

inject_fault() {
    case "$FAULT" in
        worker-kill|executor-kill) ssh -o ConnectTimeout=5 "$FAULT_NODE" "pkill -9 -f '[d]eploy.worker.Worker'" 2>/dev/null || true ;;
        tm-kill)     ssh -o ConnectTimeout=5 "$FAULT_NODE" "pkill -9 -f '[T]askManagerRunner'" 2>/dev/null || true ;;
        broker-kill) ${FAULT_KILL_CMD:+bash -c "$FAULT_KILL_CMD"} || ssh -o ConnectTimeout=5 "$FAULT_NODE" "pkill -9 -f '[k]afka.Kafka'" 2>/dev/null || true ;;
        netem)       for n in $NET_NODES; do bash bench/net_emulate.sh apply "$n" "$DELAY" "$LOSS" 0 $((POST_FAULT_S+30)) >>"$D/net.log" 2>&1 || true; done ;;
        *) log "unknown FAULT=$FAULT"; exit 1 ;;
    esac
    log "fault injected: $FAULT on ${FAULT_NODE}/${NET_NODES}"
}
heal_fault() {
    case "$FAULT" in
        worker-kill|executor-kill) ssh -o ConnectTimeout=5 "$FAULT_NODE" "$SPARK_HOME/sbin/start-worker.sh spark://stackie1:7077" 2>/dev/null || true ;;
        tm-kill)     ssh -o ConnectTimeout=5 "$FAULT_NODE" "$FLINK_HOME/bin/taskmanager.sh start" 2>/dev/null || true ;;
        broker-kill) ${FAULT_HEAL_CMD:+bash -c "$FAULT_HEAL_CMD"} || ssh -o ConnectTimeout=5 "$FAULT_NODE" "nohup $KAFKA_BIN/kafka-server-start.sh -daemon /opt/kafka/config/server.properties" 2>/dev/null || true ;;
        netem)       net_clear_all ;;
    esac
}

# ── run ──────────────────────────────────────────────────────────────────────────
log "=== FAULT $RUN_ID (sink=$SINK engine=$ENGINE fault=$FAULT rate=$RATE) ==="
ensure_services "$ENGINE"
kafka_wipe
sink_start
log "warm-up ${WARM_UP_S}s"; sleep "$WARM_UP_S"
BASE_COUNT=0
if [[ "$CHECK_CORRECTNESS" == 1 ]]; then
    BASE_COUNT=$(count_committed 2>/dev/null | tail -1); BASE_COUNT="${BASE_COUNT:-0}"
    log "baseline committed rows = $BASE_COUNT; producing $PASSES passes of $SLICE"
    producer_passes
else
    producer_start
fi

# sampler covers the whole window; fault-at = PRE_FAULT_S into sampling
DUR=$(( PRE_FAULT_S + POST_FAULT_S ))
nohup "$PY" bench/platform_sampler.py --sink "$SINK" --engine "$ENGINE" \
    ${SAMP_TBL:+--table "$SAMP_TBL"} \
    ${ENGINE:+$([[ "$ENGINE" == flink ]] && echo "--group lakehouse-flink")} \
    --duration "$DUR" --fault-at "$PRE_FAULT_S" --baseline-window-s "$PRE_FAULT_S" \
    --out "$D/sampler.csv" > "$D/sampler.log" 2>&1 &
SAMP=$!

# netem also gets a transport-latency probe (net_probe.py) during the post-fault window
NET_LINE=""
sleep "$PRE_FAULT_S"
inject_fault
if [[ "$FAULT" == netem ]]; then
    NET_LINE=$("$PY" bench/net_probe.py --topic "$TOPIC" --seconds "$POST_FAULT_S" --label "$FAULT" 2>>"$D/net.log" || echo "$FAULT,0,NA,NA,NA")
fi
wait "$SAMP" 2>/dev/null || true
heal_fault

# ── raw correctness: let all K passes finish, drain, reconcile committed vs expected ──
if [[ "$CHECK_CORRECTNESS" == 1 ]]; then
    log "waiting for $PASSES producer passes to finish, then draining"
    wait "$PROD_WRAP" 2>/dev/null || true
    "$PY" bench/raw_recovery_check.py --sink "$SINK" --engine "$ENGINE" \
        ${SAMP_TBL:+--table "$SAMP_TBL"} ${GRP:+--group "$GRP"} \
        --passes "$PASSES" --slice "$SLICE" --baseline-count "$BASE_COUNT" \
        --stable-samples "$STABLE" --drain-timeout "$DRAIN_TIMEOUT" \
        --out "$CHK" 2>&1 | tee -a "$D/correctness.log" || log "correctness check failed (see correctness.log)"
fi
producer_stop; sink_stop

# ── assemble result row ─────────────────────────────────────────────────────────
s="$D/sampler.csv.summary"
csv_val() { awk -F, -v c="$2" 'NR==1{for(i=1;i<=NF;i++)if($i==c)k=i} NR==2{print $k}' "$1" 2>/dev/null; }
NET_P50=$(echo "$NET_LINE" | cut -d, -f3); NET_P95=$(echo "$NET_LINE" | cut -d, -f4); NET_P99=$(echo "$NET_LINE" | cut -d, -f5)
# raw correctness columns (blank when CHK absent / aggregated run)
DATASET=$([[ "$RAW" == 1 ]] && echo raw || echo aggregated)
C_PASS=$([[ "$CHECK_CORRECTNESS" == 1 ]] && echo "$PASSES" || echo "")
{
  echo "run_id,arch,sink,engine,codec,rate_rps,slice,phase,fault,commit_hash,recovery_s,tput_drop_pct,peak_lag_records,max_freshness_spike_ms,commit_stall_s,net_delay_ms,net_loss_pct,net_p50_ms,net_p95_ms,net_p99_ms,dataset,passes,expected,committed_delta,missing_rows,duplicate_rows,exactly_once"
  echo "${RUN_ID},${ARCH},${SINK},${ENGINE},${CODEC},${RATE},${SLICE},fault,${FAULT},${COMMIT},$(csv_val "$s" recovery_s),$(csv_val "$s" tput_drop_pct),$(csv_val "$s" peak_lag_records),$(csv_val "$s" max_freshness_spike_ms),$(csv_val "$s" commit_stall_s),$([[ "$FAULT" == netem ]] && echo "$DELAY" || echo ""),$([[ "$FAULT" == netem ]] && echo "$LOSS" || echo ""),${NET_P50:-},${NET_P95:-},${NET_P99:-},${DATASET},${C_PASS},$(csv_val "$CHK" expected),$(csv_val "$CHK" committed_delta),$(csv_val "$CHK" missing_rows),$(csv_val "$CHK" duplicate_rows),$(csv_val "$CHK" exactly_once)"
} > "$D/summary.csv"
log "=== fault done -> $D/summary.csv ==="
