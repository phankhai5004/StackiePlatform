#!/usr/bin/env bash
# R2 — SPE fault-recovery test (Spark vs Flink), mirrors streamline Fig. 10.
#
# Runs the top-K engine against a sustained real-time stream, then disconnects
# one worker (Spark Worker or Flink TaskManager) on stackie2 for ~120 s and
# restores it, sampling throughput / consumer-lag / latency every 2 s. Output is
# a timeseries CSV + a recovery summary, consumed by bench/viz_fault_recovery.py.
#
#   bash bench/run_fault_recovery.sh spark
#   bash bench/run_fault_recovery.sh flink
#
# Prerequisites (cluster vantage):
#   * data/medium_sorted present (uv run python bench/extract_medium_sorted.py).
#   * Doris ufms.topk_cells reachable; engine writes there via Stream Load.
#   * Spark: engines/spark/topk.py already checkpoints (/tmp/checkpoints/topk_*),
#     so micro-batch recovery is automatic on executor loss.
#   * Flink: engines/flink/java/topkj.jar must be built AND the job must enable
#     checkpointing + a restart strategy for graceful TM-loss recovery; the
#     current TopKJob uses a batch-mode sink ("no checkpoint needed"). Without a
#     restart strategy a TM kill fails the job (still a valid, if harsher, data
#     point: report it as "no automatic recovery").
#
# Measures (derived in the summary + viz):
#   recovery time (fault -> throughput back to baseline), throughput drop %,
#   peak lag, latency spike. Uses PRODUCER_REALTIME=1 (latency meaningful;
#   accuracy is not the object of this test).

set -uo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate 2>/dev/null || true

ENGINE="${1:?usage: run_fault_recovery.sh <spark|flink>}"
case "$ENGINE" in spark|flink) ;; *) echo "engine must be spark|flink"; exit 1 ;; esac

KAFKA_HOME="${KAFKA_HOME:-/home/khai/kafka}"
[[ -x "$KAFKA_HOME/bin/kafka-consumer-groups.sh" ]] || KAFKA_HOME=/opt/kafka
SPARK_HOME="${SPARK_HOME:-/opt/spark}"
FLINK_HOME="${FLINK_HOME:-/opt/flink}"
PY="$(pwd)/.venv/bin/python"

BS=stackie1:9092,stackie2:9092,stackie3:9092
TOPIC="${TOPIC:-ufms.telemetry}"
RATE="${RATE:-20000}"                 # sustained producer rate (rps)
ORDERED_DIR="${ORDERED_DIR:-data/medium_sorted}"
WARM_S="${WARM_S:-60}"                # warm-up before fault
HEALTHY_S="${HEALTHY_S:-30}"          # healthy steady-state before fault
FAULT_S="${FAULT_S:-120}"            # worker down duration
MAX_RECOVER_S="${MAX_RECOVER_S:-240}" # cap on recovery polling after restore
VICTIM="${VICTIM:-stackie2}"          # node whose worker/TM is disconnected

RUN_ID="fault_${ENGINE}_$(date +%s)"
OUT=results/fault; mkdir -p "$OUT"
LOG="$OUT/${RUN_ID}.log"
TS="$OUT/${RUN_ID}_timeseries.csv"

# Engine consumer group (must match the engine's own group.id):
#   spark -> topk-spark-<run_id>   (engines/spark/topk.py)
#   flink -> topk-flinkj-<run_id>  (engines/flink/java/topk/TopKJob.java)
if [[ "$ENGINE" == "spark" ]]; then GROUP="topk-spark-${RUN_ID}"; else GROUP="topk-flinkj-${RUN_ID}"; fi

log() { echo "[fault] $(date '+%H:%M:%S') $*" | tee -a "$LOG"; }

# ── sampler: sink output rate, lag, latency, window progress ─────────────────
# Throughput is measured as the Doris sink output rate (top-K rows written per
# second). This is the cross-engine progress signal: Spark Structured Streaming
# keeps Kafka offsets in its checkpoint, NOT in a Kafka consumer group, so
# kafka-consumer-groups --describe returns nothing for Spark. Consumer-group lag
# is still recorded (meaningful for Flink, which commits offsets on checkpoint).
PREV_CNT=-1; PREV_T=-1
sample() {  # $1 = event label
  local t=$(( $(date +%s) - T0 ))
  # window_end is a DATETIME; UNIX_TIMESTAMP() makes it a space-free integer so
  # awk parses cleanly and the progress value increases monotonically.
  local row cnt we lat
  row=$(timeout 8 mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e \
    "SELECT COUNT(*), IFNULL(UNIX_TIMESTAMP(MAX(window_end)),0) FROM topk_cells WHERE run_id='${RUN_ID}';" 2>/dev/null)
  cnt=$(echo "$row" | awk '{print $1+0}'); we=$(echo "$row" | awk '{print $2+0}')
  # latency of the most recent emitted window (no NOW()/timezone dependency)
  lat=$(timeout 8 mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -B -e \
    "SELECT IFNULL(CAST(AVG(latency_ms) AS SIGNED),-1) FROM topk_cells WHERE run_id='${RUN_ID}' AND window_end=(SELECT MAX(window_end) FROM topk_cells WHERE run_id='${RUN_ID}');" 2>/dev/null | awk '{print $1+0}')
  [[ "$lat" == "-1" || -z "$lat" ]] && lat=""
  # consumer-group lag is skipped during sampling: kafka-consumer-groups.sh
  # spawns a JVM per call (~3s), which inflated the fault-phase wall-clock far
  # beyond FAULT_S. Spark commits no group offsets anyway; cumulative sink rows
  # and window_end are the recovery signal here.
  local lag=0
  local now thr=0; now=$(date +%s)
  if [[ $PREV_CNT -ge 0 && $now -gt $PREV_T ]]; then
    thr=$(( (cnt - PREV_CNT) / (now - PREV_T) )); [[ $thr -lt 0 ]] && thr=0
  fi
  PREV_CNT=$cnt; PREV_T=$now
  echo "$(date +%s),$t,$1,$thr,${lag:-0},$lat,$cnt,$we" >> "$TS"
  log "t=${t}s $1 sink+=${thr}/s lag=${lag:-0} lat=${lat:-NA}ms rows=${cnt} we=${we}"
}

# ── worker disconnect / restore ──────────────────────────────────────────────
worker_stop() {
  if [[ "$ENGINE" == "spark" ]]; then
    ssh -o ConnectTimeout=8 "$VICTIM" "$SPARK_HOME/sbin/stop-worker.sh" 2>>"$LOG" || \
      ssh -o ConnectTimeout=8 "$VICTIM" "pkill -f '[d]eploy.worker.Worker'" 2>>"$LOG" || true
  else
    ssh -o ConnectTimeout=8 "$VICTIM" "$FLINK_HOME/bin/taskmanager.sh stop" 2>>"$LOG" || \
      ssh -o ConnectTimeout=8 "$VICTIM" "pkill -f '[T]askManagerRunner'" 2>>"$LOG" || true
  fi
}
worker_start() {
  if [[ "$ENGINE" == "spark" ]]; then
    ssh -o ConnectTimeout=8 "$VICTIM" "$SPARK_HOME/sbin/start-worker.sh spark://stackie1:7077" 2>>"$LOG" || true
  else
    ssh -o ConnectTimeout=8 "$VICTIM" "$FLINK_HOME/bin/taskmanager.sh start" 2>>"$LOG" || true
  fi
}

# ── start engine ─────────────────────────────────────────────────────────────
log "=== R2 fault-recovery start: engine=$ENGINE run_id=$RUN_ID victim=$VICTIM ==="
[[ -d "$ORDERED_DIR" ]] || { log "ERROR: $ORDERED_DIR missing (extract_medium_sorted.py)"; exit 1; }

ENGINE_PID=""; FLINK_JOB=""
if [[ "$ENGINE" == "spark" ]]; then
  rm -rf "/tmp/checkpoints/topk_${RUN_ID}"
  nohup env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" \
    "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 \
    --conf spark.sql.shuffle.partitions=12 \
    engines/spark/topk.py --algo ss --epsilon 0.01 --k 10 \
    --run-id "$RUN_ID" --topic "$TOPIC" \
    > "$OUT/${RUN_ID}_engine.log" 2>&1 &
  ENGINE_PID=$!
  log "spark-submit pid=$ENGINE_PID"
else
  SUBMIT=$("$FLINK_HOME/bin/flink" run -d -c topk.TopKJob engines/flink/java/topkj.jar \
    -p 12 --algo ss --epsilon 0.01 --k 10 --run-id "$RUN_ID" --parallelism 12 \
    --topic "$TOPIC" --window-size 300 --slide-size 10 --watermark 30 \
    2>&1 | tee "$OUT/${RUN_ID}_engine.log")
  FLINK_JOB=$(echo "$SUBMIT" | grep -oP 'JobID \K[0-9a-f]+' | head -1)
  log "flink job_id=${FLINK_JOB:-UNKNOWN}"
fi

# ── start sustained real-time producer (looping, like cluster/live_demo.sh) ──
nohup bash -c "
  while true; do
    PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --ordered-dir '$ORDERED_DIR' --rate-rps $RATE --topic '$TOPIC'
  done
" > "$OUT/${RUN_ID}_producer.log" 2>&1 &
PROD_WRAP=$!
log "producer wrapper pid=$PROD_WRAP rate=${RATE}rps"

echo "epoch_s,t_s,event,throughput,lag,latency_ms,sink_rows,window_end" > "$TS"
T0=$(date +%s)

log "Phase 0: warm-up ${WARM_S}s"; sleep "$WARM_S"

log "Phase 1: healthy ${HEALTHY_S}s"
for _ in $(seq 1 $((HEALTHY_S/2))); do sample healthy; sleep 2; done

log ">>> disconnecting ${ENGINE} worker on ${VICTIM} <<<"
worker_stop; sample fault_injected

log "Phase 2: degraded ${FAULT_S}s"
for _ in $(seq 1 $((FAULT_S/2))); do sample degraded; sleep 2; done

log ">>> restoring ${ENGINE} worker on ${VICTIM} <<<"
worker_start; sample worker_restored

# Recovery is detected by the engine emitting a window NEWER than any present at
# restore (window_end advances) plus at least one fresh batch of sink rows. This
# is robust to the bursty, per-slide nature of the windowed sink, unlike a raw
# rows/s threshold.
WE_AT_RESTORE=$(tail -1 "$TS" | cut -d, -f8)
CNT_AT_RESTORE=$(tail -1 "$TS" | cut -d, -f7)
BASE=$(awk -F, '$3=="healthy"{print $4}' "$TS" | sort -n | awk '{a[NR]=$1} END{print (NR? a[int((NR+1)/2)] : 0)}')
log "Phase 3: recovery (until fresh window emitted or ${MAX_RECOVER_S}s); restore we=${WE_AT_RESTORE} rows=${CNT_AT_RESTORE}"
R_START=$(date +%s)
while true; do
  TNOW=$(( $(date +%s) - R_START ))
  [[ $TNOW -ge $MAX_RECOVER_S ]] && { log "recovery cap ${MAX_RECOVER_S}s reached"; sample recover_timeout; break; }
  sample recovering
  CUR_WE=$(tail -1 "$TS" | cut -d, -f8)
  CUR_CNT=$(tail -1 "$TS" | cut -d, -f7)
  if [[ "${CUR_WE:-0}" -gt "${WE_AT_RESTORE:-0}" && "${CUR_CNT:-0}" -gt "${CNT_AT_RESTORE:-0}" && $TNOW -ge 8 ]]; then
    log "recovered: fresh window emitted (we ${WE_AT_RESTORE} -> ${CUR_WE})"; sample recovered; break
  fi
  sleep 2
done

# ── teardown ─────────────────────────────────────────────────────────────────
log "stopping producer + engine"
kill "$PROD_WRAP" 2>/dev/null || true
pkill -P "$PROD_WRAP" 2>/dev/null || true
pkill -f "engines/producer/producer.py --ordered-dir ${ORDERED_DIR}" 2>/dev/null || true
if [[ "$ENGINE" == "spark" ]]; then
  [[ -n "$ENGINE_PID" ]] && kill "$ENGINE_PID" 2>/dev/null || true
else
  [[ -n "$FLINK_JOB" ]] && "$FLINK_HOME/bin/flink" cancel "$FLINK_JOB" 2>/dev/null || true
fi
# make sure the victim worker is back up for the next run
worker_start

# ── summary ─────────────────────────────────────────────────────────────────
FAULT_T=$(awk -F, '$3=="fault_injected"{print $2; exit}' "$TS")
RESTORE_T=$(awk -F, '$3=="worker_restored"{print $2; exit}' "$TS")
RECOV_T=$(awk -F, '$3=="recovered"{print $2; exit}' "$TS")
PEAK_LAG=$(awk -F, 'NR>1 && $5 ~ /^[0-9]+$/ {if($5>m)m=$5} END{print m+0}' "$TS")
MIN_THR=$(awk -F, '$3=="degraded" && $4 ~ /^[0-9]+$/ {if(n++==0||$4<m)m=$4} END{print m+0}' "$TS")
log "=== R2 SUMMARY ($ENGINE) ==="
log "baseline_thr=${BASE}/s  min_thr_degraded=${MIN_THR}/s  peak_lag=${PEAK_LAG}"
log "fault@t=${FAULT_T}s restore@t=${RESTORE_T}s recovered@t=${RECOV_T:-not-reached}s"
[[ -n "${RECOV_T:-}" && -n "${FAULT_T:-}" ]] && log "recovery_time=$((RECOV_T-FAULT_T))s (from fault)"
log "timeseries: $TS"
log "=== R2 done $(date) ==="
