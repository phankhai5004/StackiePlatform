#!/usr/bin/env bash
# RAW static axes: Axis 2 query + Axis 3 footprint + Axis 4b schema on ONE identical RAW dataset
# (879k raw telemetry rows) loaded into fresh iceberg + doris tables. Profile-grouped. Detached.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}" FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
AGG="${AGG:-s3a://stackie-thesis/shared/raw_med}"
LOG="results/platform/_raw_static.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
PB() { echo "[rawstatic] $(date '+%T') $*" | tee -a "$LOG"; }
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
    spark_up
}
query_summary() {  # $1=q_cold.csv $2=arch $3=sink $4=out_dir
    { echo "run_id,arch,sink,engine,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
      for q in Q1 Q2 Q3; do c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$1"); echo "$(basename $4),$2,$3,spark,query,${COMMIT},${q},${c},"; done
    } > "$4/summary.csv"; }

PB "########## RAW STATIC START ##########"
start_lakehouse
PB ">>> build RAW shared parquet"
SS bench/build_shared_dataset.py --stage agg --slice medium --window-s -1 --agg-path "$AGG" >>"$LOG" 2>&1

# ── ICEBERG raw: load + footprint + query(cold,--raw) + schema ────────────────────
drop_ice shared_raw_ice
SS bench/build_shared_dataset.py --stage iceberg --table shared_raw_ice --engine spark --codec zstd --agg-path "$AGG" >>"$LOG" 2>&1 || PB "WARN ice load"
d="$OUT/rawstatic_fp_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
SS bench/iceberg_footprint.py --engine spark --codec zstd --table shared_raw_ice --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN ice fp"
PB "ice fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
IT="iceberg.ufms.shared_raw_ice"
dq="$OUT/rawstatic_query_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
SS bench/query_latency.py --sink iceberg --engine spark --table "$IT" --raw --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN ice query"
query_summary "$dq/q_cold.csv" lakehouse iceberg "$dq"
ds="$OUT/rawstatic_schema_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
SS bench/schema_evolution.py --sink iceberg --engine spark --table "$IT" --raw --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "WARN ice schema"

# ── DORIS raw: create + load + footprint + query(cold,--raw) + schema ─────────────
start_lambda
DORIS "DROP TABLE IF EXISTS shared_raw_doris;" >/dev/null
DORIS "CREATE TABLE shared_raw_doris (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='ZSTD');" | grep -i error && PB "WARN doris create" || true
SS bench/build_shared_dataset.py --stage doris --table shared_raw_doris --agg-path "$AGG" >>"$LOG" 2>&1 || PB "WARN doris load"
PB "wait 130s doris SHOW DATA lag"; sleep 130
d="$OUT/rawstatic_fp_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
"$PY" bench/storage_footprint.py --sink doris --table shared_raw_doris --codec zstd --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN doris fp"
PB "doris fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
dq="$OUT/rawstatic_query_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
"$PY" bench/query_latency.py --sink doris --table shared_raw_doris --raw --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN doris query"
query_summary "$dq/q_cold.csv" lambda doris "$dq"
ds="$OUT/rawstatic_schema_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
"$PY" bench/schema_evolution.py --sink doris --table shared_raw_doris --raw --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "WARN doris schema"

PB "########## RAW STATIC DONE ##########"
touch "$OUT/_raw_static.DONE"
