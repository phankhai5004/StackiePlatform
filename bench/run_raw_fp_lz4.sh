#!/usr/bin/env bash
# LZ4 footprint pass over the three RAW datasets (dense 879k / sparse-comp 897k /
# sparse-scale 3.9M), both stores, for the lz4-only footprint comparison requested
# 2026-07-03. Reuses the shared parquets already on RustFS; fresh uniquely-named
# tables per (dataset, store); doris tables created with explicit "compression"="LZ4"
# (FE default is ZSTD), iceberg with write.parquet.compression-codec=lz4.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
LOG="results/platform/_raw_fp_lz4.log"
OUT="results/platform"
PB() { echo "[fplz4] $(date '+%T') $*" | tee -a "$LOG"; }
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
    for i in $(seq 1 30); do
        n=$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -N -e "SHOW BACKENDS;" 2>/dev/null | awk -F'\t' '$10=="true"' | wc -l)
        [ "${n:-0}" -ge 2 ] && { PB "backends alive: $n"; break; }; sleep 10
    done
    spark_up
}

# dataset name -> parquet path
DS_NAMES=(dense comp scale)
DS_PATHS=(s3a://stackie-thesis/shared/raw_med s3a://stackie-thesis/shared/raw_comp s3a://stackie-thesis/shared/raw_large)

PB "########## RAW LZ4 FOOTPRINT START ##########"

start_lakehouse
for i in "${!DS_NAMES[@]}"; do
    ds="${DS_NAMES[$i]}"; path="${DS_PATHS[$i]}"; tbl="fp4_${ds}_ice"
    PB ">>> iceberg lz4 $ds ($path)"
    drop_ice "$tbl"
    SS bench/build_shared_dataset.py --stage iceberg --table "$tbl" --engine spark \
        --codec lz4 --agg-path "$path" >>"$LOG" 2>&1 || PB "WARN ice load $ds"
    d="$OUT/rawlz4${ds}_fp_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
    SS bench/iceberg_footprint.py --engine spark --codec lz4 --table "$tbl" \
        --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN ice fp $ds"
    PB "ice $ds: $(tail -1 "$d/summary.csv" 2>/dev/null)"
    drop_ice "$tbl"
done

start_lambda
for i in "${!DS_NAMES[@]}"; do
    ds="${DS_NAMES[$i]}"; path="${DS_PATHS[$i]}"; tbl="fp4_${ds}_doris"
    PB ">>> doris lz4 $ds ($path)"
    DORIS "DROP TABLE IF EXISTS $tbl;" >/dev/null
    DORIS "CREATE TABLE $tbl (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='LZ4');" | grep -i error && PB "WARN create $tbl" || true
    DORIS "SHOW TABLES LIKE '$tbl';" | grep -q "$tbl" || { PB "FATAL: $tbl missing"; exit 1; }
    SS bench/build_shared_dataset.py --stage doris --table "$tbl" \
        --agg-path "$path" >>"$LOG" 2>&1 || PB "WARN doris load $ds"
    PB "wait 130s SHOW DATA lag"; sleep 130
    d="$OUT/rawlz4${ds}_fp_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
    "$PY" bench/storage_footprint.py --sink doris --table "$tbl" --codec lz4 \
        --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN doris fp $ds"
    PB "doris $ds: $(tail -1 "$d/summary.csv" 2>/dev/null)"
    DORIS "DROP TABLE IF EXISTS $tbl;" >/dev/null
done

PB "########## RAW LZ4 FOOTPRINT DONE ##########"
touch "$OUT/_raw_fp_lz4.DONE"
