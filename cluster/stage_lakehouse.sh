#!/usr/bin/env bash
# stage_lakehouse.sh — stage the lakehouse connector jars + Spark configs on all
# nodes so the Iceberg / Delta / Hudi table formats work on Spark 3.5.8 (Scala
# 2.12) and Flink 1.20.1. Idempotent: skips jars already present.
#
#   bash cluster/stage_lakehouse.sh            # download + distribute + patch config
#   bash cluster/stage_lakehouse.sh --check    # report what is present, change nothing
#
# Run from a host with root SSH to all nodes (e.g. stackie1). Versions are pinned
# to the latest stable releases compatible with this cluster (see
# docs/platform_benchmark_plan.md "Platform bring-up").

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

CHECK_ONLY=0; [[ "${1:-}" == "--check" ]] && CHECK_ONLY=1
S() { ssh -o BatchMode=yes -o ConnectTimeout=8 "$1" "${@:2}"; }
log() { echo "[stage] $*"; }

MAVEN=https://repo1.maven.org/maven2
CACHE=/opt/jars-cache
SPARK_JARS="$SPARK_HOME/jars"
FLINK_LIB="$FLINK_HOME/lib"

# coord "group:artifact:version" -> maven URL
url_of() { local g a v; IFS=: read -r g a v <<<"$1"; echo "$MAVEN/${g//.//}/$a/$v/$a-$v.jar"; }
jar_of() { local g a v; IFS=: read -r g a v <<<"$1"; echo "$a-$v.jar"; }

# Scope: Doris + Iceberg only (Delta/Hudi dropped — not Flink-compatible on RustFS).
# Jars for Spark workers (/opt/spark/jars). Iceberg runtime already staged; these add
# Hadoop s3a + AWS SDK for the Lambda raw-Parquet landing.
SPARK_COORDS=(
    org.apache.hadoop:hadoop-aws:3.3.4
    com.amazonaws:aws-java-sdk-bundle:1.12.262
)
# Jars for Flink TMs (/opt/flink/lib). Kafka + Doris connectors + Iceberg runtime
# (self-contained uber-jars).
FLINK_COORDS=(
    org.apache.flink:flink-sql-connector-kafka:3.4.0-1.20
    org.apache.doris:flink-doris-connector-1.20:26.0.0
    org.apache.iceberg:iceberg-flink-runtime-1.20:1.11.0
)

download_to_cache() {  # fetch all coords into $CACHE on stackie1
    S stackie1 "mkdir -p $CACHE"
    for c in "${SPARK_COORDS[@]}" "${FLINK_COORDS[@]}"; do
        local j; j=$(jar_of "$c")
        if S stackie1 "test -s $CACHE/$j"; then
            log "cached: $j"
        else
            log "download: $j"
            S stackie1 "curl -fsSL '$(url_of "$c")' -o $CACHE/$j" \
                || { log "FAILED download $c"; return 1; }
        fi
    done
}

distribute() {  # copy cached jars into each node's spark/flink dirs
    for h in $NODES; do
        S "$h" "mkdir -p $SPARK_JARS $FLINK_LIB"
        for c in "${SPARK_COORDS[@]}"; do
            local j; j=$(jar_of "$c")
            S "$h" "test -s $SPARK_JARS/$j" && continue
            log "$h spark <- $j"
            # pull from stackie1's cache (stackie1 has root ssh to itself too)
            S "$h" "scp -o BatchMode=yes stackie1:$CACHE/$j $SPARK_JARS/$j" || log "WARN copy $j to $h"
        done
        for c in "${FLINK_COORDS[@]}"; do
            local j; j=$(jar_of "$c")
            S "$h" "test -s $FLINK_LIB/$j" && continue
            log "$h flink <- $j"
            S "$h" "scp -o BatchMode=yes stackie1:$CACHE/$j $FLINK_LIB/$j" || log "WARN copy $j to $h"
        done
        # Lakehouse-on-Flink needs jars Flink does not ship, pulled from the spark
        # jars staged above: iceberg S3FileIO (aws v2 bundle), Hadoop classes
        # (iceberg + hudi), and Hadoop s3a + aws v1 SDK (hudi writes via s3a://).
        for j in iceberg-aws-bundle-1.11.0.jar hadoop-client-api-3.3.4.jar \
                 hadoop-client-runtime-3.3.4.jar hadoop-aws-3.3.4.jar \
                 aws-java-sdk-bundle-1.12.262.jar; do
            S "$h" "test -s $FLINK_LIB/$j || { test -s $SPARK_JARS/$j && cp $SPARK_JARS/$j $FLINK_LIB/; }" || true
        done
        # Flink S3 plugin: ship the bundled flink-s3-fs-hadoop into plugins/.
        S "$h" "p=\$(ls $FLINK_HOME/opt/flink-s3-fs-hadoop-*.jar 2>/dev/null | head -1);
                if [ -n \"\$p\" ]; then mkdir -p $FLINK_HOME/plugins/s3-fs-hadoop;
                  cp -n \"\$p\" $FLINK_HOME/plugins/s3-fs-hadoop/; fi"
    done
}

check() {
    for h in $NODES; do
        echo "── $h ──"
        S "$h" "echo '  spark/jars:'; ls $SPARK_JARS | grep -iE 'iceberg|delta|hudi|hadoop-aws|aws-java-sdk' | sed 's/^/    /' || echo '    none';
                echo '  flink/lib:'; ls $FLINK_LIB | grep -iE 'iceberg|delta|hudi' | sed 's/^/    /' || echo '    none';
                echo '  flink s3 plugin:'; ls $FLINK_HOME/plugins/s3-fs-hadoop/ 2>/dev/null | sed 's/^/    /' || echo '    none'"
    done
}

if [[ $CHECK_ONLY -eq 1 ]]; then check; exit 0; fi

push_spark_defaults() {  # render spark-defaults.conf.tmpl, push to every node
    local tmpl=cluster/templates/spark/spark-defaults.conf.tmpl
    [[ -f "$tmpl" ]] || { log "WARN: $tmpl missing, skip config push"; return 0; }
    local rendered; rendered="$(sed "s/@@STACKIE_PASS@@/$STACKIE_PASS/g" "$tmpl")"
    for h in $NODES; do
        printf '%s\n' "$rendered" | S "$h" "cat > $SPARK_HOME/conf/spark-defaults.conf" \
            && log "$h <- spark-defaults.conf" || log "WARN push spark-defaults to $h"
    done
}

log "downloading jars to $CACHE on stackie1…"; download_to_cache || exit 1
log "distributing to all nodes…";              distribute
log "pushing spark-defaults.conf (Iceberg REST + Delta/Hudi extensions)…"; push_spark_defaults
log "done. verify: bash cluster/stage_lakehouse.sh --check"
check
