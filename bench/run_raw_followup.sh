#!/usr/bin/env bash
# RAW follow-up axes (user-approved 2026-07-03), profile-grouped, detached:
#   A1 composition-controlled footprint: whole-vehicle 879k subset of the LARGE parquet
#      -> fresh tables both stores -> footprint. Isolates composition from size.
#   A2 schema evolution on RAW tables with the fixed --raw reader probe (real
#      reader_downtime_s instead of the window_end artifact), on the 3.9M scale tables.
#   A3 raw under-write query: Q1-Q3 cold then under live 10k events/s raw ingest,
#      fresh 879k tables, delta = uw - cold.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}" FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
RAW_LARGE="${RAW_LARGE:-s3a://stackie-thesis/shared/raw_large}"
RAW_MED="${RAW_MED:-s3a://stackie-thesis/shared/raw_med}"
RAW_COMP="${RAW_COMP:-s3a://stackie-thesis/shared/raw_comp}"
UW_RATE="${UW_RATE:-10000}"
LOG="results/platform/_raw_followup.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
PB() { echo "[rawfup] $(date '+%T') $*" | tee -a "$LOG"; }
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
DORIS_RAW_DDL() {  # $1 = table name; $2 = "emit" -> add emit_t (streaming raw-sink schema)
    local extra=""
    [ "${2:-}" = "emit" ] && extra=", emit_t datetime(3) NULL"
    DORIS "DROP TABLE IF EXISTS $1;" >/dev/null
    DORIS "CREATE TABLE $1 (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL${extra}) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt, 'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='ZSTD');" | grep -i error && PB "WARN create $1" || true
    DORIS "SHOW TABLES LIKE '$1';" | grep -q "$1" || { PB "FATAL: $1 missing after CREATE"; exit 1; }
}
uw_summary() {  # $1=q_cold.csv $2=q_uw.csv $3=arch $4=sink $5=out_dir
    { echo "run_id,arch,sink,engine,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
      for q in Q1 Q2 Q3; do
        c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$1")
        cm=$(awk -F, -v q="$q" '$1==q{print $7}' "$1")
        um=$(awk -F, -v q="$q" '$1==q{print $7}' "$2")
        d=$(awk -v a="${um:-nan}" -v b="${cm:-nan}" 'BEGIN{ if (a=="nan"||b=="nan"||a==""||b=="") print "NA"; else printf "%.1f", a-b }')
        echo "$(basename $5),$3,$4,spark,query,${COMMIT},${q},${c},${d}"
      done
    } > "$5/summary.csv"; }
producer_loop_start() {  # $1=rate $2=log
    nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py \
--csv-dir data/medium --rate-rps $1; done" > "$2" 2>&1 &
    echo $! > "$OUT/_fup_producer.pid"
}
producer_stop() {
    [ -f "$OUT/_fup_producer.pid" ] && kill "$(cat "$OUT/_fup_producer.pid")" 2>/dev/null || true
    pkill -f "[e]ngines/producer/producer.py --csv-dir data/medium" 2>/dev/null || true
    rm -f "$OUT/_fup_producer.pid"
}

PB "########## RAW FOLLOW-UP START ##########"
A3_ONLY="${A3_ONLY:-0}"    # A3_ONLY=1 -> skip A1/A2 (re-run just the under-write axis)

# ─────────────────────────── LAKEHOUSE PHASE ───────────────────────────
start_lakehouse

if [ "$A3_ONLY" != "1" ]; then
PB ">>> A1 subset build (whole-vehicle 879k from large)"
SS bench/build_shared_dataset.py --stage subset --agg-path "$RAW_LARGE" \
    --out-path "$RAW_COMP" --rows-target 879441 >>"$LOG" 2>&1 || PB "WARN subset build"

PB ">>> A1 iceberg comp load + footprint"
drop_ice comp_raw_ice
SS bench/build_shared_dataset.py --stage iceberg --table comp_raw_ice --engine spark \
    --codec zstd --agg-path "$RAW_COMP" >>"$LOG" 2>&1 || PB "WARN comp ice load"
d="$OUT/rawcomp_fp_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
SS bench/iceberg_footprint.py --engine spark --codec zstd --table comp_raw_ice \
    --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN comp ice fp"
PB "A1 ice fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"

PB ">>> A2 iceberg raw schema evolution (fixed probe, 3.9M table)"
ds="$OUT/rawschema_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
SS bench/schema_evolution.py --sink iceberg --engine spark --table scale_raw_ice \
    --raw --settle-s 25 --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "WARN ice schema"
PB "A2 ice: $(tail -1 "$ds/schema.csv" 2>/dev/null)"
fi

PB ">>> A3 iceberg under-write"
# Pin BOTH passes to the same literal query window from the BULK dataset: with
# PRODUCER_REALTIME live ingest a floating MAX(event_t)-3600 window swallows every live
# row, so cold vs under-write would time different result sets (the old "no doris
# penalty" was a crashed sink; the first fixed run measured +35s of result growth).
UW_CUT=$("$PY" - <<PYEOF
import duckdb
con = duckdb.connect(); con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='stackie1:9000'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='rustfsadmin'; SET s3_secret_access_key='1234abcd';")
print(con.execute("SELECT MAX(event_t)-3600 FROM read_parquet('s3://stackie-thesis/shared/raw_med/*.parquet')").fetchone()[0])
PYEOF
)
PB "A3 pinned query window cutoff=$UW_CUT"
drop_ice uw_raw_ice
SS bench/build_shared_dataset.py --stage iceberg --table uw_raw_ice --engine spark \
    --codec zstd --agg-path "$RAW_MED" --add-emit-t >>"$LOG" 2>&1 || PB "WARN uw ice load"
dq="$OUT/rawuw_query_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
SS bench/query_latency.py --sink iceberg --engine spark --table iceberg.ufms.uw_raw_ice \
    --raw --cutoff "$UW_CUT" --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN uw ice cold"
SS engines/spark/lakehouse_sink.py --sink iceberg --raw --table uw_raw_ice \
    --trigger-s 5 >>"$LOG" 2>&1 &
SINK_PID=$!
producer_loop_start "$UW_RATE" "$OUT/_fup_prod_ice.log"
sleep 60
SS bench/query_latency.py --sink iceberg --engine spark --table iceberg.ufms.uw_raw_ice \
    --raw --cutoff "$UW_CUT" --mode under-write --reps 10 --out "$dq/q_uw.csv" >>"$LOG" 2>&1 || PB "WARN uw ice uw"
producer_stop; kill "$SINK_PID" 2>/dev/null || true
pkill -f "[l]akehouse_sink.py --sink iceberg --raw --table uw_raw_ice" 2>/dev/null || true; sleep 5
uw_summary "$dq/q_cold.csv" "$dq/q_uw.csv" lakehouse iceberg "$dq"
PB "A3 ice: $(tail -3 "$dq/summary.csv" 2>/dev/null | tr '\n' ' ')"
drop_ice uw_raw_ice

# ─────────────────────────── LAMBDA PHASE ───────────────────────────
start_lambda

if [ "$A3_ONLY" != "1" ]; then
PB ">>> A1 doris comp load + footprint"
DORIS_RAW_DDL comp_raw_doris
SS bench/build_shared_dataset.py --stage doris --table comp_raw_doris \
    --agg-path "$RAW_COMP" >>"$LOG" 2>&1 || PB "WARN comp doris load"
PB "wait 130s SHOW DATA lag"; sleep 130
d="$OUT/rawcomp_fp_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
"$PY" bench/storage_footprint.py --sink doris --table comp_raw_doris --codec zstd \
    --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "WARN comp doris fp"
PB "A1 doris fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"

PB ">>> A2 doris raw schema evolution (fixed probe, 3.9M table)"
ds="$OUT/rawschema_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
"$PY" bench/schema_evolution.py --sink doris --table scale_raw_doris --raw \
    --settle-s 5 --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "WARN doris schema"
PB "A2 doris: $(tail -1 "$ds/schema.csv" 2>/dev/null)"
fi

PB ">>> A3 doris under-write"
DORIS_RAW_DDL uw_raw_doris emit
SS bench/build_shared_dataset.py --stage doris --table uw_raw_doris \
    --agg-path "$RAW_MED" --add-emit-t >>"$LOG" 2>&1 || PB "WARN uw doris load"
dq="$OUT/rawuw_query_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
"$PY" bench/query_latency.py --sink doris --table uw_raw_doris --raw --cutoff "$UW_CUT" \
    --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN uw doris cold"
SS engines/spark/lakehouse_sink.py --sink doris --raw --table uw_raw_doris \
    --trigger-s 5 >>"$LOG" 2>&1 &
SINK_PID=$!
producer_loop_start "$UW_RATE" "$OUT/_fup_prod_doris.log"
sleep 60
"$PY" bench/query_latency.py --sink doris --table uw_raw_doris --raw --cutoff "$UW_CUT" \
    --mode under-write --reps 10 --out "$dq/q_uw.csv" >>"$LOG" 2>&1 || PB "WARN uw doris uw"
producer_stop; kill "$SINK_PID" 2>/dev/null || true
pkill -f "[l]akehouse_sink.py --sink doris --raw --table uw_raw_doris" 2>/dev/null || true; sleep 5
uw_summary "$dq/q_cold.csv" "$dq/q_uw.csv" lambda doris "$dq"
PB "A3 doris: $(tail -3 "$dq/summary.csv" 2>/dev/null | tr '\n' ' ')"
DORIS "DROP TABLE IF EXISTS uw_raw_doris;" >/dev/null

PB "########## RAW FOLLOW-UP DONE ##########"
touch "$OUT/_raw_followup.DONE"
