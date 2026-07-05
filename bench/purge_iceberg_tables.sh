#!/usr/bin/env bash
# Drop + purge the bloated platform iceberg tables via the Gravitino Iceberg REST catalog.
#
# The streaming sinks platform_cells_spark / platform_cells_flink accumulated thousands of
# per-commit appends across every ingest/fault/100k run, so RustFS (12-drive erasure cluster)
# can no longer list their prefixes (list_objects_v2 > 2 min) -- which broke reset_sink and the
# footprint measurement. A server-side REST drop with purgeRequested=true deletes the files
# Iceberg knows about through its manifests, without any client-side listing. The sinks recreate
# the tables (CREATE IF NOT EXISTS) on the next run.
#
# Run under the LAKEHOUSE profile (gravitino up). Best-effort + verified:
#   bash bench/purge_iceberg_tables.sh
set -uo pipefail
cd "$(dirname "$0")/.."

REST="${ICEBERG_REST:-http://stackie1:9181/iceberg}"
NS="${NS:-ufms}"
TABLES="${TABLES:-platform_cells_spark platform_cells_flink}"
log() { echo "[purge] $(date '+%T') $*"; }

log "catalog tables before:"
curl -s --max-time 15 "$REST/v1/namespaces/$NS/tables" 2>/dev/null | head -c 600; echo

for t in $TABLES; do
    log "DROP+PURGE $NS.$t (server-side; may take a while on a huge table) ..."
    code=$(curl -s -o /tmp/_purge_$t.out -w '%{http_code}' --max-time 1800 \
        -X DELETE "$REST/v1/namespaces/$NS/tables/$t?purgeRequested=true" 2>/dev/null || echo "000")
    log "  $t -> http $code $(head -c 200 /tmp/_purge_$t.out 2>/dev/null)"
done

log "catalog tables after:"
curl -s --max-time 15 "$REST/v1/namespaces/$NS/tables" 2>/dev/null | head -c 600; echo
log "done. Any objects purge could not reach are orphans; the listing-free footprint measures"
log "the recreated table from its own current snapshot, so they no longer affect results."
