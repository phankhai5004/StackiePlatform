#!/usr/bin/env bash
# RAW scale-validity axes: Axis 2 query + Axis 3 footprint on ONE identical RAW dataset at
# LARGE scale (data/large, ~5M rows; the pre-exported large slice) loaded into fresh iceberg
# + doris tables. Same tooling as bench/run_raw_static.sh (879k rows) so the two runs give a
# query-latency-vs-size + footprint-vs-size comparison. Profile-grouped. Detached.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}" FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
AGG="${AGG:-s3a://stackie-thesis/shared/raw_large}"
SLICE="${SLICE:-large}"
LOG="results/platform/_raw_scale.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
PB() { echo "[rawscale] $(date '+%T') $*" | tee -a "$LOG"; }
SS() { env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
         --master spark://stackie1:7077 --conf spark.cores.max=8 "$@"; }
DORIS() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }
drop_ice() { curl -s -o /dev/null --max-time 60 -X DELETE \
    "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/$1?purgeRequested=true" 2>/dev/null || true; }
spark_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1 || { "$SPARK_HOME/sbin/start-master.sh"; "$SPARK_HOME/sbin/start-workers.sh"; sleep 8; }; }
start_lakehouse() {
    PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    bash cluster/install_gravitino.sh start >>"$LOG" 2>&1 || true; sleep 12; spark_up
}
start_lambda() {
    PB "=== LAMBDA ==="; bash cluster/install_gravitino.sh stop >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done
    # FE answering SELECT 1 is not enough: CREATE TABLE needs live BEs (the first run
    # raced this and the load then hit "table not found"). Wait for 2 Alive backends.
    for i in $(seq 1 30); do
        n=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -N -e "SHOW BACKENDS;" 2>/dev/null | awk -F'\t' '$10=="true"' | wc -l)
        [ "${n:-0}" -ge 2 ] && { PB "backends alive: $n"; break; }; sleep 10
    done
    spark_up
}
query_summary() {  # $1=q_cold.csv $2=arch $3=sink $4=out_dir
    { echo "run_id,arch,sink,engine,slice,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
      for q in Q1 Q2 Q3; do c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$1"); echo "$(basename $4),$2,$3,spark,${SLICE},query,${COMMIT},${q},${c},"; done
    } > "$4/summary.csv"; }

PB "########## RAW SCALE (slice=$SLICE) START ##########"
# DORIS_ONLY=1 skips the parquet build + iceberg leg (already measured; the first run's
# doris leg failed on a create/BE-readiness race and only that half needs re-running).
if [ "${DORIS_ONLY:-0}" != "1" ]; then
start_lakehouse
PB ">>> build RAW shared parquet ($SLICE)"
SS bench/build_shared_dataset.py --stage agg --slice "$SLICE" --window-s -1 --agg-path "$AGG" >>"$LOG" 2>&1

# ── ICEBERG raw large: load + footprint + query(cold,--raw) ───────────────────────
drop_ice scale_raw_ice
SS bench/build_shared_dataset.py --stage iceberg --table scale_raw_ice --engine spark --codec zstd --agg-path "$AGG" >>"$LOG" 2>&1 || PB "WARN ice load"
d="$OUT/rawscale_fp_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
SS bench/iceberg_footprint.py --engine spark --codec zstd --table scale_raw_ice --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN ice fp"
PB "ice fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
IT="iceberg.ufms.scale_raw_ice"
dq="$OUT/rawscale_query_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
SS bench/query_latency.py --sink iceberg --engine spark --table "$IT" --raw --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN ice query"
query_summary "$dq/q_cold.csv" lakehouse iceberg "$dq"
PB "ice query: $(tail -3 "$dq/q_cold.csv" 2>/dev/null | tr '\n' ' ')"
fi

# ── DORIS raw large: create + load + footprint + query(cold,--raw) ────────────────
start_lambda
DORIS "DROP TABLE IF EXISTS scale_raw_doris;" >/dev/null
# schema = the raw parquet columns + derived event_dt (stage_doris adds it): the connector
# rejects a write when a table column has no matching input column (emit_t did that).
DORIS "CREATE TABLE scale_raw_doris (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='ZSTD');" | grep -i error && PB "WARN doris create" || true
if ! DORIS "SHOW TABLES LIKE 'scale_raw_doris';" | grep -q scale_raw_doris; then
    PB "FATAL: scale_raw_doris does not exist after CREATE -- aborting doris leg"
    exit 1
fi
SS bench/build_shared_dataset.py --stage doris --table scale_raw_doris --agg-path "$AGG" >>"$LOG" 2>&1 || PB "WARN doris load"
PB "wait 130s doris SHOW DATA lag"; sleep 130
d="$OUT/rawscale_fp_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
"$PY" bench/storage_footprint.py --sink doris --table scale_raw_doris --codec zstd --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN doris fp"
PB "doris fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
dq="$OUT/rawscale_query_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
"$PY" bench/query_latency.py --sink doris --table scale_raw_doris --raw --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN doris query"
query_summary "$dq/q_cold.csv" lambda doris "$dq"
PB "doris query: $(tail -3 "$dq/q_cold.csv" 2>/dev/null | tr '\n' ' ')"

PB "########## RAW SCALE DONE ##########"
touch "$OUT/_raw_scale.DONE"
