#!/usr/bin/env bash
# Axis 2 read-under-write penalty across the size x cadence grid, RAW shape, Doris vs
# Iceberg, Spark. Per cell per store: load the grid table (+emit_t), pin a fixed literal
# query window (MAX(event_t)-3600 from the cell parquet), time Q1-Q3 cold, then time them
# again under a live raw-ingest feed; delta = uw - cold. Emits run_id rawgrid<cell>_uw_...
# with slice=<cell> so bench/viz_platform.py::fig_grid_uw picks them up.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"; export KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
LOG="results/platform/_raw_grid_uw.log"; OUT="results/platform"; mkdir -p "$OUT"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
UW_RATE="${UW_RATE:-10000}"; CELLS="${CELLS:-dense1m sparse1m dense10m sparse10m}"
BE_HOSTS="${BE_HOSTS:-bd-3 bd-4 bd-5 bd-6}"
declare -A DSP=( [dense1m]=s3a://stackie-thesis/shared/raw_dense_1m [sparse1m]=s3a://stackie-thesis/shared/raw_sparse_1m
                 [dense10m]=s3a://stackie-thesis/shared/raw_dense_10m [sparse10m]=s3a://stackie-thesis/shared/raw_sparse_10m )
declare -A DSB=( [dense1m]=raw_dense_1m [sparse1m]=raw_sparse_1m [dense10m]=raw_dense_10m [sparse10m]=raw_sparse_10m )
PB(){ echo "[griduw] $(date '+%T') $*" | tee -a "$LOG"; }
SS(){ env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" --master spark://stackie1:7077 --conf spark.cores.max=8 "$@"; }
DORIS(){ mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }
drop_ice(){ curl -s -o /dev/null --max-time 60 -X DELETE "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/$1?purgeRequested=true" 2>/dev/null || true; }
start_lakehouse(){ PB "=== LAKEHOUSE ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    ssh -o ConnectTimeout=8 stackie1 "systemctl start stackie-gravitino" >>"$LOG" 2>&1 || true; sleep 12; }
start_lambda(){ PB "=== LAMBDA ==="; ssh -o ConnectTimeout=8 stackie1 "systemctl stop stackie-gravitino" >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in $BE_HOSTS; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done; }
cutoff_of(){ "$PY" - "$1" <<'PYEOF'
import sys,duckdb
con=duckdb.connect(); con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("SET s3_endpoint='stackie1:9000'; SET s3_use_ssl=false; SET s3_url_style='path';"
            "SET s3_access_key_id='rustfsadmin'; SET s3_secret_access_key='1234abcd';")
print(con.execute(f"SELECT MAX(event_t)-3600 FROM read_parquet('s3://stackie-thesis/shared/{sys.argv[1]}/*.parquet')").fetchone()[0])
PYEOF
}
uw_summary(){ # $1=cold $2=uw $3=arch $4=sink $5=dir $6=cell
    { echo "run_id,arch,sink,engine,slice,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
      for q in Q1 Q2 Q3; do
        c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$1")
        cm=$(awk -F, -v q="$q" '$1==q{print $7}' "$1"); um=$(awk -F, -v q="$q" '$1==q{print $7}' "$2")
        d=$(awk -v a="${um:-nan}" -v b="${cm:-nan}" 'BEGIN{if(a=="nan"||b=="nan"||a==""||b==""){print "NA"}else{printf "%.1f",a-b}}')
        echo "$(basename $5),$3,$4,spark,$6,query,${COMMIT},${q},${c},${d}"
      done; } > "$5/summary.csv"; }
prod_start(){ nohup bash -c "while true; do PRODUCER_REALTIME=1 '$PY' engines/producer/producer.py --csv-dir data/$1 --rate-rps $UW_RATE; done" >"$OUT/_uw_prod.log" 2>&1 & echo $! >"$OUT/_uw_prod.pid"; }
prod_stop(){ [ -f "$OUT/_uw_prod.pid" ] && kill "$(cat "$OUT/_uw_prod.pid")" 2>/dev/null || true; pkill -f "[e]ngines/producer/producer.py --csv-dir data/" 2>/dev/null || true; rm -f "$OUT/_uw_prod.pid"; }

uw_iceberg(){ local cell="$1" t="uwg_${cell}_ice" cut d
    drop_ice "$t"
    SS bench/build_shared_dataset.py --stage iceberg --table "$t" --engine spark --codec zstd --agg-path "${DSP[$cell]}" --add-emit-t >>"$LOG" 2>&1 || PB "WARN ice load $cell"
    cut=$(cutoff_of "${DSB[$cell]}"); PB "iceberg $cell cutoff=$cut"
    d="$OUT/rawgrid${cell}_uw_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
    SS bench/query_latency.py --sink iceberg --engine spark --table "iceberg.ufms.$t" --raw --cutoff "$cut" --mode cold --reps 10 --out "$d/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN ice cold $cell"
    SS engines/spark/lakehouse_sink.py --sink iceberg --raw --table "$t" --trigger-s 5 >>"$LOG" 2>&1 & local sp=$!
    prod_start "$cell"; sleep 60
    SS bench/query_latency.py --sink iceberg --engine spark --table "iceberg.ufms.$t" --raw --cutoff "$cut" --mode under-write --reps 10 --out "$d/q_uw.csv" >>"$LOG" 2>&1 || PB "WARN ice uw $cell"
    prod_stop; kill "$sp" 2>/dev/null || true; pkill -f "[l]akehouse_sink.py --sink iceberg --raw --table $t" 2>/dev/null || true; sleep 5
    uw_summary "$d/q_cold.csv" "$d/q_uw.csv" lakehouse iceberg "$d" "$cell"; PB "ice uw $cell: $(tail -1 "$d/summary.csv")"; drop_ice "$t"; }

uw_doris(){ local cell="$1" t="uwg_${cell}_d" cut d
    DORIS "DROP TABLE IF EXISTS $t;" >/dev/null
    DORIS "CREATE TABLE $t (vehicle varchar(50) NOT NULL, event_t bigint NOT NULL, event_dt datetime NOT NULL, speed double NULL, x double NULL, y double NULL, emit_t datetime(3) NULL) ENGINE=OLAP DUPLICATE KEY(vehicle, event_t, event_dt) AUTO PARTITION BY RANGE (date_trunc(event_dt,'day')) () DISTRIBUTED BY HASH(vehicle) BUCKETS 4 PROPERTIES('replication_num'='1','compression'='LZ4');" | grep -i error && PB "WARN create $t" || true
    SS bench/build_shared_dataset.py --stage doris --table "$t" --agg-path "${DSP[$cell]}" --add-emit-t >>"$LOG" 2>&1 || PB "WARN doris load $cell"
    cut=$(cutoff_of "${DSB[$cell]}"); PB "doris $cell cutoff=$cut"; sleep 20
    d="$OUT/rawgrid${cell}_uw_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
    "$PY" bench/query_latency.py --sink doris --table "$t" --raw --cutoff "$cut" --mode cold --reps 10 --out "$d/q_cold.csv" >>"$LOG" 2>&1 || PB "WARN doris cold $cell"
    SS engines/spark/lakehouse_sink.py --sink doris --raw --table "$t" --trigger-s 5 >>"$LOG" 2>&1 & local sp=$!
    prod_start "$cell"; sleep 60
    "$PY" bench/query_latency.py --sink doris --table "$t" --raw --cutoff "$cut" --mode under-write --reps 10 --out "$d/q_uw.csv" >>"$LOG" 2>&1 || PB "WARN doris uw $cell"
    prod_stop; kill "$sp" 2>/dev/null || true; pkill -f "[l]akehouse_sink.py --sink doris --raw --table $t" 2>/dev/null || true; sleep 5
    uw_summary "$d/q_cold.csv" "$d/q_uw.csv" lambda doris "$d" "$cell"; PB "doris uw $cell: $(tail -1 "$d/summary.csv")"; DORIS "DROP TABLE IF EXISTS $t;" >/dev/null; }

PB "########## RAW GRID UNDER-WRITE START cells='$CELLS' ##########"
start_lakehouse; for cell in $CELLS; do PB ">>> iceberg uw $cell"; uw_iceberg "$cell"; done
start_lambda;    for cell in $CELLS; do PB ">>> doris uw $cell";   uw_doris   "$cell"; done
PB "########## RAW GRID UNDER-WRITE DONE ##########"; touch "$OUT/_raw_grid_uw.DONE"
