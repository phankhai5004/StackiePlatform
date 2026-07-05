#!/usr/bin/env bash
# Fresh-table iceberg footprint for the zstd-vs-lz4 codec sweep (Axis 3).
#
# The streaming sink tables platform_cells_spark/flink are bloated beyond what RustFS (12-drive
# erasure cluster) can list OR even server-side-purge (REST drop -> "Failed to acquire read lock"),
# so the normal reset_sink footprint can't run. This instead measures on FRESH uniquely-named
# tables (tiny prefix -> listable), one bounded medium pass each, for {spark,flink} x {zstd,lz4}.
# Each fresh table gets its own catalog location, so it never touches the bloated ones.
# Writes results/platform/fpcodec_<eng>_<codec>_<ts>/summary.csv (loader-compatible), then drops
# the fresh table.
#
# Run under the LAKEHOUSE profile (gravitino up, doris down), on stackie1:
#   bash bench/footprint_codec.sh
set -uo pipefail
cd "$(dirname "$0")/.."
export FLINK_HOME="${FLINK_HOME:-/opt/flink}" SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export PATH="$SPARK_HOME/bin:$FLINK_HOME/bin:/opt/kafka/bin:$PATH"
source .venv/bin/activate 2>/dev/null || true
PY="$(pwd)/.venv/bin/python"
BS="${KAFKA_BOOTSTRAP:-stackie1:9092}"
KAFKA_BIN="${KAFKA_BIN:-/opt/kafka/bin}"
TOPIC="${TOPIC:-ufms.telemetry}"
SLICE="${SLICE:-medium}"
ENGINES="${ENGINES:-spark flink}"
CODECS="${CODECS:-zstd lz4}"
WINDOW_S="${WINDOW_S:-30}"; TRIGGER_S="${TRIGGER_S:-10}"
REST="http://stackie1:9181/iceberg/v1/namespaces/ufms/tables"
OUT_ROOT="results/platform"; mkdir -p "$OUT_ROOT"
COMMIT="$(git rev-parse --short HEAD 2>/dev/null || echo unknown)"
log() { echo "[fpcodec] $(date '+%T') $*"; }

spark_is_up() { pgrep -f 'deploy.master.Master' >/dev/null 2>&1; }
flink_is_up() { pgrep -f 'StandaloneSessionClusterEntrypoint' >/dev/null 2>&1; }
spark_up() { spark_is_up && return 0; "$SPARK_HOME/sbin/start-master.sh" >/dev/null 2>&1 || true; "$SPARK_HOME/sbin/start-workers.sh" >/dev/null 2>&1 || true; sleep 8; }
flink_up() {
    flink_is_up || { "$FLINK_HOME/bin/start-cluster.sh" >/dev/null 2>&1 || true; sleep 8; }
    local i t; for i in $(seq 1 40); do
        t=$(curl -s --max-time 4 http://localhost:8081/overview 2>/dev/null | grep -oE '"slots-total":[0-9]+' | grep -oE '[0-9]+$')
        [[ "${t:-0}" -ge 4 ]] && return 0; sleep 3
    done
}
flink_down() { flink_is_up || return 0; "$FLINK_HOME/bin/stop-cluster.sh" >/dev/null 2>&1 || true; sleep 3; }

kafka_wipe() {
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics --entity-name "$TOPIC" --add-config 'retention.ms=1,segment.ms=1' 2>/dev/null || true
    local t0; t0=$(date +%s)
    until { "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -1 2>/dev/null > /tmp/_fce.txt || true
            "$KAFKA_BIN/kafka-get-offsets.sh" --bootstrap-server "$BS" --topic "$TOPIC" --time -2 2>/dev/null > /tmp/_fcb.txt || true
            diff /tmp/_fce.txt /tmp/_fcb.txt >/dev/null 2>&1; }; do sleep 3; (( $(date +%s) - t0 > 90 )) && break; done
    "$KAFKA_BIN/kafka-configs.sh" --bootstrap-server "$BS" --alter --entity-type topics --entity-name "$TOPIC" --delete-config 'retention.ms,segment.ms' 2>/dev/null || true
}
producer_once() { PRODUCER_REALTIME=1 "$PY" engines/producer/producer.py --csv-dir "data/${SLICE}" --rate-rps "${1:-10000}" --topic "$TOPIC" > "$2" 2>&1 || true; }
drop_table() { curl -s -o /dev/null --max-time 60 -X DELETE "$REST/$1?purgeRequested=true" 2>/dev/null || true; }

for eng in $ENGINES; do
  for codec in $CODECS; do
    T="platform_cells_fp_${codec}_${eng}"
    ts=$(date '+%Y%m%d_%H%M%S'); run_id="fpcodec_${eng}_${codec}_${ts}"
    d="$OUT_ROOT/$run_id"; mkdir -p "$d"
    log "=== $run_id (fresh table=$T) ==="
    drop_table "$T"                               # in case of a prior run (fresh/small -> works)
    kafka_wipe
    producer_once 10000 "$d/producer.log"
    log "bounded sink pass (iceberg $eng, codec=$codec)"
    if [[ "$eng" == spark ]]; then
        flink_down; spark_up
        rm -rf "/tmp/checkpoints/lakehouse_iceberg_once"
        env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
            --master spark://stackie1:7077 --conf spark.cores.max=10 \
            engines/spark/lakehouse_sink.py --sink iceberg --topic "$TOPIC" \
            --trigger-s "$TRIGGER_S" --codec "$codec" --table "$T" --once > "$d/engine.log" 2>&1 || log "  WARN sink nonzero"
    else
        spark_up; flink_up   # spark needed for the measure step; flink for the write
        "$FLINK_HOME/bin/flink" run -py engines/flink/lakehouse_sink.py -pyexec "$PY" -pyclientexec "$PY" \
            -- --sink iceberg --topic "$TOPIC" --window-s "$WINDOW_S" --codec "$codec" --table "$T" --once > "$d/engine.log" 2>&1 || log "  WARN sink nonzero"
    fi
    log "measure footprint (listing-free)"
    spark_up
    env PYSPARK_PYTHON="$PY" PYSPARK_DRIVER_PYTHON="$PY" "$SPARK_HOME/bin/spark-submit" \
        --master spark://stackie1:7077 --conf spark.cores.max=4 \
        bench/iceberg_footprint.py --engine "$eng" --codec "$codec" --table "$T" \
        --out "$d/summary.csv" > "$d/footprint.log" 2>&1 || log "  WARN measure nonzero"
    log "result: $(tail -1 "$d/summary.csv" 2>/dev/null)"
    drop_table "$T"                               # cleanup fresh table (small -> drops cleanly)
  done
done
log "########## codec footprint done ##########"
log "next: DELETE old iceberg footprint rows, load_platform_results.py, viz_platform.py"
touch "$OUT_ROOT/_fpcodec.DONE"
