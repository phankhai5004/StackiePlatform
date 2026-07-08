#!/usr/bin/env bash
# Doris LZ4 storage footprint (Axis 3 codec sweep, doris side).
#
# CORRECTED (2026-07-01, re-verified 2026-07-08): Doris 4.0.5 DOES support ZSTD -- the FE config
# default_compression_type=ZSTD, so an explicit "compression"="ZSTD" equals the default and is simply
# NOT echoed by SHOW CREATE (that non-echo fooled the earlier probe into the wrong "no ZSTD" claim
# that used to live in this header). Explicit "compression"="LZ4" applies and IS echoed. The streaming
# sink platform_cells_speed sets no compression property = FE default = ZSTD. This script measures an
# explicit-LZ4 copy of the same aggregated cells and emits doris/lz4 rows for both engine labels
# (Doris storage is engine-independent; kept for figure symmetry).
#
# Run under the LAMBDA/doris profile (doris up), on stackie1:
#   bash bench/footprint_codec_doris.sh
set -uo pipefail
cd "$(dirname "$0")/.."
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
SRC="${SRC:-platform_cells_speed}"          # source of the aggregated cells to copy
ENGINES="${ENGINES:-spark flink}"
CODEC="lz4"; CVAL="LZ4"                       # explicit LZ4 (FE default is ZSTD)
REPORT_WAIT_S="${REPORT_WAIT_S:-120}"        # BE->FE tablet-size report lag; SHOW DATA reads 0 before it
OUT_ROOT="results/platform"; mkdir -p "$OUT_ROOT"
T="platform_cells_fp_${CODEC}"
log() { echo "[fpdoris] $(date '+%T') $*"; }
M() { mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "$1" 2>&1; }

log "=== doris codec=$CODEC table=$T (compression=$CVAL) ==="
M "DROP TABLE IF EXISTS ${T};" >/dev/null
M "CREATE TABLE ${T} (
     \`window_end\` datetime NOT NULL,
     \`cell_id\`    varchar(24) NOT NULL,
     \`cnt\`        bigint NOT NULL,
     \`n_vehicles\` int NOT NULL,
     \`avg_speed\`  double NOT NULL,
     \`emit_t\`     datetime NULL,
     \`sink_t\`     datetime NOT NULL DEFAULT CURRENT_TIMESTAMP
   ) ENGINE=OLAP
   UNIQUE KEY(\`window_end\`, \`cell_id\`)
   DISTRIBUTED BY HASH(\`cell_id\`) BUCKETS 12
   PROPERTIES (
     \"replication_allocation\" = \"tag.location.default: 2\",
     \"enable_unique_key_merge_on_write\" = \"true\",
     \"compression\" = \"${CVAL}\"
   );" | grep -iE 'error' && { log "CREATE failed"; exit 1; } || true
log "compression applied: $(M "SHOW CREATE TABLE ${T}\G" | grep -io '"compression" = "[A-Z0-9]*"')"
log "INSERT SELECT from ${SRC}"
M "INSERT INTO ${T} SELECT window_end,cell_id,cnt,n_vehicles,avg_speed,emit_t,sink_t FROM ${SRC};" | grep -iE 'error' && log "INSERT warn" || true
log "waiting ${REPORT_WAIT_S}s for BE->FE tablet size report (SHOW DATA reads 0 before it)..."
sleep "$REPORT_WAIT_S"
log "SHOW DATA: $(M "SHOW DATA FROM ufms.${T};" | awk -v t="$T" '$1==t{print $3" "$4}')"

for eng in $ENGINES; do
    ts=$(date '+%Y%m%d_%H%M%S%N'); run_id="fpcodec_doris_${eng}_${CODEC}_${ts}"
    d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    "$PY" bench/storage_footprint.py --sink doris --engine "$eng" --table "$T" \
        --codec "$CODEC" --out "$d/summary.csv" > "$d/footprint.log" 2>&1 || log "  WARN measure ($eng) nonzero"
    log "  $eng result: $(tail -1 "$d/summary.csv" 2>/dev/null)"
done
M "DROP TABLE IF EXISTS ${T};" >/dev/null
log "dropped $T"
log "########## doris lz4 footprint done ##########"
