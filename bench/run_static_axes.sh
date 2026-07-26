#!/usr/bin/env bash
# Static axes on ONE shared identical dataset -> fair Doris-vs-Iceberg (docs/platform_benchmark_plan.md):
#   Axis 3 footprint, Axis 2 query (cold), Axis 4b schema evolution.
# The shared aggregate (bench/build_shared_dataset.py --stage agg) is written to RustFS once, then
# loaded into fresh Doris + Iceberg tables so any difference is the STORE, not the data.
# Profile-grouped; run detached on stackie1.
set -uo pipefail
cd "$(dirname "$0")/.."
export SPARK_HOME="${SPARK_HOME:-/opt/spark}" FLINK_HOME="${FLINK_HOME:-/opt/flink}"
export PATH="$SPARK_HOME/bin:$FLINK_HOME/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
AGG="${AGG:-s3a://stackie-thesis/shared/agg}"
LOG="results/platform/_static_axes.log"
OUT="results/platform"; COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
PB() { echo "[static] $(date '+%T') $*" | tee -a "$LOG"; }
SS() { env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
         --master spark://stackie1:7077 --conf spark.cores.max=8 "$@"; }
DORIS() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }
drop_ice() { curl -s -o /dev/null --max-time 60 -X DELETE \
    "http://stackie1:9181/iceberg/v1/namespaces/ufms/tables/$1?purgeRequested=true" 2>/dev/null || true; }
spark_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1 || { "$SPARK_HOME/sbin/start-master.sh"; "$SPARK_HOME/sbin/start-workers.sh"; sleep 8; }; }

start_lakehouse() {
    PB "=== LAKEHOUSE (gravitino up, doris down) ==="
    ssh -o ConnectTimeout=8 stackie1 "systemctl stop doris-fe" >>"$LOG" 2>&1 || true
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl stop doris-be" >>"$LOG" 2>&1 || true; done
    bash cluster/install_gravitino.sh start >>"$LOG" 2>&1 || true; sleep 12; spark_up
}
start_lambda() {
    PB "=== LAMBDA (doris up, gravitino down) ==="
    bash cluster/install_gravitino.sh stop >>"$LOG" 2>&1 || true
    ssh -o ConnectTimeout=8 stackie1 "systemctl start doris-fe" >>"$LOG" 2>&1 || true; sleep 12
    for h in stackie2 stackie3; do ssh -o ConnectTimeout=8 "$h" "systemctl start doris-be" >>"$LOG" 2>&1 || true; done
    for i in $(seq 1 18); do mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e "SELECT 1;" 2>/dev/null | grep -q '^1$' && break; sleep 10; done
    spark_up
}

PB "########## STATIC AXES START ##########"

# ── build the shared aggregate once (lakehouse: spark + rustfs) ──────────────────
start_lakehouse
PB ">>> build shared aggregate -> $AGG"
SS bench/build_shared_dataset.py --stage agg --slice medium --agg-path "$AGG" >>"$LOG" 2>&1

# ── ICEBERG side: load fresh tables, footprint, query(cold), schema ──────────────
for codec in zstd lz4; do
  for eng in spark flink; do
    T="shared_ice_${eng}_${codec}"; drop_ice "$T"
    PB ">>> iceberg load $T (codec=$codec)"
    SS bench/build_shared_dataset.py --stage iceberg --table "$T" --engine "$eng" --codec "$codec" --agg-path "$AGG" >>"$LOG" 2>&1 || PB "  WARN load $T"
    d="$OUT/shared_fp_iceberg_${eng}_${codec}_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
    SS bench/iceberg_footprint.py --engine "$eng" --codec "$codec" --table "$T" --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "  WARN fp $T"
    PB "  fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
  done
done
# query (cold) + schema on the representative shared iceberg table (spark/zstd)
IT="iceberg.ufms.shared_ice_spark_zstd"
dq="$OUT/shared_query_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
PB ">>> iceberg query(cold) on $IT"
SS bench/query_latency.py --sink iceberg --engine spark --table "$IT" --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "  WARN ice query"
{ echo "run_id,arch,sink,engine,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
  for q in Q1 Q2 Q3; do c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$dq/q_cold.csv"); echo "$(basename $dq),lakehouse,iceberg,spark,query,${COMMIT},${q},${c},"; done
} > "$dq/summary.csv"
ds="$OUT/shared_schema_iceberg_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
PB ">>> iceberg schema-evo on $IT"
SS bench/schema_evolution.py --sink iceberg --engine spark --table "$IT" --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "  WARN ice schema"

# ── DORIS side: create fresh codec tables, load, footprint, query(cold), schema ──
start_lambda
# Doris FE default_compression_type=ZSTD; verify explicit ZSTD vs LZ4 actually differ, else label accordingly.
for codec in zstd lz4; do
  CV=$([ "$codec" = zstd ] && echo ZSTD || echo LZ4)
  T="shared_doris_${codec}"
  PB ">>> doris load $T (compression=$CV)"
  DORIS "DROP TABLE IF EXISTS $T;" >/dev/null
  DORIS "CREATE TABLE $T (\`window_end\` datetime NOT NULL, \`cell_id\` varchar(24) NOT NULL, \`cnt\` bigint NOT NULL, \`n_vehicles\` int NOT NULL, \`avg_speed\` double NOT NULL, \`emit_t\` datetime NULL, \`sink_t\` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP) ENGINE=OLAP UNIQUE KEY(\`window_end\`,\`cell_id\`) DISTRIBUTED BY HASH(\`cell_id\`) BUCKETS 12 PROPERTIES(\"replication_allocation\"=\"tag.location.default: 2\",\"enable_unique_key_merge_on_write\"=\"true\",\"compression\"=\"$CV\");" | grep -i error && PB "  CREATE $T err" || true
  SS bench/build_shared_dataset.py --stage doris --table "$T" --agg-path "$AGG" >>"$LOG" 2>&1 || PB "  WARN load $T"
  PB "  waiting 130s for doris SHOW DATA report lag"; sleep 130
  PB "  compression: $(DORIS "SHOW CREATE TABLE $T\G" | grep -io '\"compression\" = \"[A-Z0-9]*\"')  size: $(DORIS "SHOW DATA FROM ufms.$T;" | awk -v t="$T" '$1==t{print $3" "$4}')"
  d="$OUT/shared_fp_doris_${codec}_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$d"
  "$PY" bench/storage_footprint.py --sink doris --engine spark --table "$T" --codec "$codec" --out "$d/summary.csv" >>"$LOG" 2>&1 || PB "  WARN fp $T"
  PB "  fp: $(tail -1 "$d/summary.csv" 2>/dev/null)"
done
# query(cold) + schema on the representative doris table (zstd)
DT="shared_doris_zstd"
dq="$OUT/shared_query_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$dq"
PB ">>> doris query(cold) on $DT"
"$PY" bench/query_latency.py --sink doris --table "$DT" --mode cold --reps 10 --out "$dq/q_cold.csv" >>"$LOG" 2>&1 || PB "  WARN doris query"
{ echo "run_id,arch,sink,engine,phase,commit_hash,query_id,query_p50_ms,query_p95_ms,query_p99_ms,query_mean_ms,query_delta_uw_ms"
  for q in Q1 Q2 Q3; do c=$(awk -F, -v q="$q" '$1==q{print $4","$5","$6","$7}' "$dq/q_cold.csv"); echo "$(basename $dq),lambda,doris,spark,query,${COMMIT},${q},${c},"; done
} > "$dq/summary.csv"
ds="$OUT/shared_schema_doris_$(date +%Y%m%d_%H%M%S)"; mkdir -p "$ds"
PB ">>> doris schema-evo on $DT"
"$PY" bench/schema_evolution.py --sink doris --table "$DT" --out "$ds/schema.csv" >>"$LOG" 2>&1 || PB "  WARN doris schema"

PB "########## STATIC AXES DONE ##########"
touch "$OUT/_static_axes.DONE"
