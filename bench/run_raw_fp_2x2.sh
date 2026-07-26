#!/usr/bin/env bash
# Size x composition 2x2: RAW footprint (lz4, both stores) + Axis-2 query on the four
# datasets {dense,sparse} x {1M,10M}, each a whole-vehicle band slice built by
# build_shared_dataset.py --stage raw_band and staged to RustFS. Replaces the old
# L-shaped scale study (dense-879k / comp-897k / scale-3.9M). Profile-grouped: all four
# iceberg legs under LAKEHOUSE, then all four doris legs under LAMBDA (15GiB nodes can
# host only one architecture at a time). run_ids feed viz_platform SCALE_SETS as
# rawlz4<ds>_{fp,query}_*. Detached-friendly.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
LOG="results/platform/_raw_fp_2x2.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
QO="${QUERY_ONLY:-0}"   # QUERY_ONLY=1: skip footprint + compaction waits, re-run queries only
DO="${DORIS_ONLY:-0}"   # DORIS_ONLY=1: skip the iceberg leg (re-run only the doris tables)
SO="${SCHEMA_ONLY:-0}"  # SCHEMA_ONLY=1: skip footprint + query, run the Axis-4b ALTER instead
PB() { echo "[2x2] $(date '+%T') $*" | tee -a "$LOG"; }
SS() { env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
         --master spark://stackie1:7077 --conf spark.cores.max=8 "$@"; }
DORIS() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }
drop_ice() { curl -s -o /dev/null --max-time 60 -X DELETE \
    "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/$1?purgeRequested=true" 2>/dev/null || true; }
spark_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1 || { "$SPARK_HOME/sbin/start-master.sh"; "$SPARK_HOME/sbin/start-workers.sh"; sleep 8; }; }
# bd BE nodes (Doris backends bd-3..6) + coordinator (FE + Gravitino) via /etc/hosts alias
BE_HOSTS="${BE_HOSTS:-bd-3 bd-4 bd-5 bd-6}"
start_lakehouse() {
    PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12; spark_up
}
start_lambda() {
    PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done
    for i in $(seq 1 30); do
        n=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -N -e "SHOW BACKENDS;" 2>/dev/null | awk -F'\t' '$10=="true"' | wc -l)
        [ "${n:-0}" -ge 2 ] && { PB "backends alive: $n"; break; }; sleep 10
    done
    spark_up
}
query_summary() {  # $1=q_cold.csv $2=arch $3=sink $4=out_dir $5=slice
    { echo "run_id,arch,sink,engine,slice,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
      for q in Q1 Q2 Q3; do c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$1"); echo "$(basename $4),$2,$3,spark,$5,query,${COMMIT},${q},${c},"; done
    } > "$4/summary.csv"; }

# DS_LIST env-overridable for a reduced smoke (e.g. DS_LIST="dense1m"); default = full 2x2 grid
read -ra DS_NAMES <<< "${DS_LIST:-dense1m sparse1m dense10m sparse10m}"
declare -A _DSP=( [dense1m]=s3a://stackie-thesis/shared/raw_dense_1m [sparse1m]=s3a://stackie-thesis/shared/raw_sparse_1m
                  [dense10m]=s3a://stackie-thesis/shared/raw_dense_10m [sparse10m]=s3a://stackie-thesis/shared/raw_sparse_10m )
DS_PATHS=(); for _d in "${DS_NAMES[@]}"; do DS_PATHS+=("${_DSP[$_d]}"); done

PB "########## RAW 2x2 FOOTPRINT+QUERY START (commit $COMMIT) ##########"

# ── all four ICEBERG legs (lz4): load -> footprint -> query ────────────────────────
if [ "$DO" != "1" ]; then
start_lakehouse
for i in "${!DS_NAMES[@]}"; do
    ds="${DS_NAMES[$i]}"; path="${DS_PATHS[$i]}"; tbl="fp5_${ds}_ice"
    PB ">>> iceberg lz4 $ds ($path)"
    drop_ice "$tbl"
    SS bench/build_shared_dataset.py --stage iceberg --table "$tbl" --engine spark \
        --codec lz4 --agg-path "$path" >>"$LOG" 2>&1 || PB "WARN ice load $ds"
    if [ "$QO" != "1" ] && [ "$SO" != "1" ]; then
        d="$OUT/rawlz4${ds}_fp_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
        SS bench/iceberg_footprint.py --engine spark --codec lz4 --table "$tbl" \
            --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN ice fp $ds"
        PB "ice fp $ds: $(tail -1 "$d/summary.csv" 2>/dev/null)"
    fi
    if [ "$SO" = "1" ]; then
        dsc="$OUT/rawlz4${ds}_schema_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dsc"
        SS bench/schema_evolution.py --sink iceberg --engine spark --table "iceberg.ufms.$tbl" \
            --raw --settle-s 25 --out "$dsc/schema.csv" >>"$LOG" 2>&1 || PB "WARN ice schema $ds"
        PB "ice schema $ds: $(tail -1 "$dsc/schema.csv" 2>/dev/null)"
    else
        dq="$OUT/rawlz4${ds}_query_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
        SS bench/query_latency.py --sink iceberg --engine spark --table "iceberg.ufms.$tbl" \
            --raw --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN ice query $ds"
        query_summary "$dq/q_cold.csv" lakehouse iceberg "$dq" "$ds"
        PB "ice query $ds: $(tail -3 "$dq/q_cold.csv" 2>/dev/null | tr '\n' ' ')"
    fi
    drop_ice "$tbl"
done
fi

# ── all four DORIS legs (lz4): create -> load -> footprint -> query ────────────────
start_lambda
for i in "${!DS_NAMES[@]}"; do
    ds="${DS_NAMES[$i]}"; path="${DS_PATHS[$i]}"; tbl="fp5_${ds}_doris"
    PB ">>> doris lz4 $ds ($path)"
    DORIS "DROP TABLE IF EXISTS $tbl;" >/dev/null
    DORIS "CREATE TABLE $tbl (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='LZ4');" | grep -i error && PB "WARN create $tbl" || true
    DORIS "SHOW TABLES LIKE '$tbl';" | grep -q "$tbl" || { PB "FATAL: $tbl missing"; exit 1; }
    SS bench/build_shared_dataset.py --stage doris --table "$tbl" \
        --agg-path "$path" >>"$LOG" 2>&1 || PB "WARN doris load $ds"
    if [ "$QO" != "1" ] && [ "$SO" != "1" ]; then
        WAIT=$([[ "$ds" == *10m ]] && echo 220 || echo 130)
        PB "wait ${WAIT}s doris compaction/SHOW DATA lag"; sleep "$WAIT"
        d="$OUT/rawlz4${ds}_fp_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
        "$PY" bench/storage_footprint.py --sink doris --table "$tbl" --codec lz4 \
            --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN doris fp $ds"
        PB "doris fp $ds: $(tail -1 "$d/summary.csv" 2>/dev/null)"
    else
        PB "no-footprint mode: brief settle"; sleep 20
    fi
    if [ "$SO" = "1" ]; then
        dsc="$OUT/rawlz4${ds}_schema_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dsc"
        "$PY" bench/schema_evolution.py --sink doris --table "$tbl" --raw --settle-s 5 \
            --out "$dsc/schema.csv" >>"$LOG" 2>&1 || PB "WARN doris schema $ds"
        PB "doris schema $ds: $(tail -1 "$dsc/schema.csv" 2>/dev/null)"
    else
        dq="$OUT/rawlz4${ds}_query_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
        "$PY" bench/query_latency.py --sink doris --table "$tbl" --raw --mode cold --reps 10 \
            --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN doris query $ds"
        query_summary "$dq/q_cold.csv" lambda doris "$dq" "$ds"
        PB "doris query $ds: $(tail -3 "$dq/q_cold.csv" 2>/dev/null | tr '\n' ' ')"
    fi
    DORIS "DROP TABLE IF EXISTS $tbl;" >/dev/null
done

PB "########## RAW 2x2 DONE ##########"
touch "$OUT/_raw_fp_2x2.DONE"
