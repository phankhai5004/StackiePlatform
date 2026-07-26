#!/usr/bin/env bash
# Long-duration maintenance-debt study (raw shape), Part B of the 2026-07-03 follow-up:
# per store, stream raw events at RATE for DURATION seconds into a fresh table while
# bench/longevity_sampler.py records rows / bytes / file-or-version counts / snapshots /
# visibility age every INTERVAL s. Iceberg epilogue: footprint before maintenance ->
# iceberg_maintain.py (rewrite_data_files + rewrite_manifests + expire_snapshots) ->
# footprint after (the maintenance-debt repayment number). Profile-grouped. Detached.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}" FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
DURATION="${DURATION:-5400}"
INTERVAL="${INTERVAL:-60}"
RATE="${RATE:-10000}"
SLICE="${SLICE:-medium}"   # feed dir data/<SLICE> (grid-only study uses a grid dataset)
LOG="results/platform/_raw_longevity.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
PB() { echo "[rawlong] $(date '+%T') $*" | tee -a "$LOG"; }
SS() { env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
         --master spark://stackie1:7077 --conf spark.cores.max=8 "$@"; }
DORIS() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }
drop_ice() { curl -s -o /dev/null --max-time 60 -X DELETE \
    "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/$1?purgeRequested=true" 2>/dev/null || true; }
spark_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1 || { "$SPARK_HOME/sbin/start-master.sh"; "$SPARK_HOME/sbin/start-workers.sh"; sleep 8; }; }
start_lakehouse() {
    PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in bd-3 bd-4 bd-5 bd-6; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12; spark_up
}
start_lambda() {
    PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in bd-3 bd-4 bd-5 bd-6; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done
    for i in $(seq 1 30); do
        n=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -N -e "SHOW BACKENDS;" 2>/dev/null | awk -F'\t' '$10=="true"' | wc -l)
        [ "${n:-0}" -ge 2 ] && { PB "backends alive: $n"; break; }; sleep 10
    done
    spark_up
}
producer_loop_start() {  # $1=log
    nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py \
--csv-dir 'data/${SLICE}' --rate-rps $RATE; done" > "$1" 2>&1 &
    echo $! > "$OUT/_long_producer.pid"
}
producer_stop() {
    [ -f "$OUT/_long_producer.pid" ] && kill "$(cat "$OUT/_long_producer.pid")" 2>/dev/null || true
    pkill -f "[e]ngines/producer/producer.py --csv-dir data/${SLICE}" 2>/dev/null || true
    rm -f "$OUT/_long_producer.pid"
}

PB "########## RAW LONGEVITY START (duration=${DURATION}s rate=${RATE}) ##########"

# ─────────────────────────── ICEBERG (lakehouse) ───────────────────────────
if [ "${DORIS_ONLY:-0}" != "1" ]; then
start_lakehouse
drop_ice long_raw_ice
rm -rf /tmp/checkpoints/lakehouse_iceberg
d="$OUT/rawlong_iceberg_spark_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
SS engines/spark/lakehouse_sink.py --sink iceberg --raw --table long_raw_ice \
    --trigger-s 5 >>"$LOG" 2>&1 &
SINK_PID=$!
sleep 20
producer_loop_start "$d/producer.log"
PB "iceberg longevity: sampling ${DURATION}s"
"$PY" bench/longevity_sampler.py --sink iceberg --table long_raw_ice \
    --duration "$DURATION" --interval "$INTERVAL" --rate-rps "$RATE" --out "$d" \
    >>"$LOG" 2>&1 || PB "WARN ice sampler"
producer_stop; kill "$SINK_PID" 2>/dev/null || true
pkill -f "[l]akehouse_sink.py --sink iceberg --raw --table long_raw_ice" 2>/dev/null || true; sleep 10
PB "iceberg footprint BEFORE maintenance"
SS bench/iceberg_footprint.py --engine spark --codec zstd --table long_raw_ice \
    --out "$d/fp_before.csv" >>"$LOG" 2>&1 || PB "WARN ice fp before"
PB "fp_before: $(tail -1 "$d/fp_before.csv" 2>/dev/null)"
PB "iceberg maintenance (rewrite + expire)"
SS bench/iceberg_maintain.py --engine spark --table long_raw_ice >>"$LOG" 2>&1 || PB "WARN maintain"
SS bench/iceberg_footprint.py --engine spark --codec zstd --table long_raw_ice \
    --out "$d/fp_after.csv" >>"$LOG" 2>&1 || PB "WARN ice fp after"
PB "fp_after: $(tail -1 "$d/fp_after.csv" 2>/dev/null)"
PB "ice summary: $(tail -1 "$d/summary.csv" 2>/dev/null)"
drop_ice long_raw_ice
fi

# ─────────────────────────── DORIS (lambda) ───────────────────────────
start_lambda
DORIS "DROP TABLE IF EXISTS long_raw_doris;" >/dev/null
DORIS "CREATE TABLE long_raw_doris (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL, emit_t datetime(3) NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='ZSTD');" | grep -i error && PB "WARN doris create" || true
DORIS "SHOW TABLES LIKE 'long_raw_doris';" | grep -q long_raw_doris || { PB "FATAL: long_raw_doris missing"; exit 1; }
rm -rf /tmp/checkpoints/lakehouse_doris
d="$OUT/rawlong_doris_spark_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
SS engines/spark/lakehouse_sink.py --sink doris --raw --table long_raw_doris \
    --trigger-s 5 >>"$LOG" 2>&1 &
SINK_PID=$!
sleep 20
producer_loop_start "$d/producer.log"
PB "doris longevity: sampling ${DURATION}s"
"$PY" bench/longevity_sampler.py --sink doris --table long_raw_doris \
    --duration "$DURATION" --interval "$INTERVAL" --rate-rps "$RATE" --out "$d" \
    >>"$LOG" 2>&1 || PB "WARN doris sampler"
producer_stop; kill "$SINK_PID" 2>/dev/null || true
pkill -f "[l]akehouse_sink.py --sink doris --raw --table long_raw_doris" 2>/dev/null || true; sleep 10
PB "doris final footprint (post-compaction settle 300s)"
sleep 300
"$PY" bench/storage_footprint.py --sink doris --table long_raw_doris --codec zstd \
    --out "$d/fp_final.csv" >>"$LOG" 2>&1 || PB "WARN doris fp"
PB "fp_final: $(tail -1 "$d/fp_final.csv" 2>/dev/null)"
PB "doris summary: $(tail -1 "$d/summary.csv" 2>/dev/null)"
DORIS "DROP TABLE IF EXISTS long_raw_doris;" >/dev/null

PB "########## RAW LONGEVITY DONE ##########"
touch "$OUT/_raw_longevity.DONE"
