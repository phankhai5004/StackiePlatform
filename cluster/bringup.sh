#!/usr/bin/env bash
# bringup.sh — start/stop/status the cluster services in dependency order, with a
# per-architecture profile. Run from a host with root SSH access to all bd nodes.
#
#   bash cluster/bringup.sh start [all|lambda|lakehouse]   # default: all
#   bash cluster/bringup.sh stop                           # stops everything
#   bash cluster/bringup.sh status
#
#   lambda    = chrony, kafka, doris (FE+BE), spark            (no gravitino)
#   lakehouse = chrony, kafka, gravitino, spark               (no doris)
#   all       = everything above + grafana
#
# bd notes: RustFS is the PLATFORM's (not managed here). Flink is EXCLUDED.
# systemd-managed services (kafka/doris/grafana/chrony) are controlled as root;
# Spark's bundled scripts run as the hpcc service user. Roles come from cluster.env
# (COORD_NODE / BE_NODES / KAFKA_NODES).

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

ACTION="${1:-status}"
PROFILE="${2:-all}"
S()  { ssh -o BatchMode=yes -o ConnectTimeout=8 "root@$1" "${@:2}"; }              # S <host> <cmd...>  (as root)
log() { echo "[bringup] $*"; }

want() {  # want <service> — is this service in the current profile?
    case "$1" in
        doris)     [[ "$PROFILE" == lambda || "$PROFILE" == all ]] ;;
        gravitino) [[ "$PROFILE" == lakehouse || "$PROFILE" == all ]] ;;
        grafana)   [[ "$PROFILE" == all ]] ;;
        *)         return 0 ;;   # chrony/kafka/spark: always
    esac
}

start_profile() {
    log "profile: $PROFILE"
    if [[ "${USE_CHRONY:-1}" == "1" ]]; then
        log "chrony…";  for h in $NODES; do S "$h" "systemctl restart chrony" || true; done
    else
        log "chrony… skipped (USE_CHRONY=0; using platform time sync)"
    fi

    log "kafka (brokers: $KAFKA_NODES)…"
    for h in $KAFKA_NODES; do S "$h" "systemctl start kafka"; done

    if want doris; then
        log "doris FE ($COORD_NODE)…"; S "$COORD_NODE" "systemctl start doris-fe" || true
        sleep 10
        log "doris BE ($BE_NODES)…"
        for h in $BE_NODES; do S "$h" "systemctl start doris-be" || true; done
    fi

    if want gravitino; then
        log "gravitino iceberg-rest ($COORD_NODE)…"; S "$COORD_NODE" "systemctl start stackie-gravitino" || true
    fi

    log "spark master ($COORD_NODE)…"; S "$COORD_NODE" "systemctl start stackie-spark-master" || true
    log "spark workers ($SPARK_WORKER_NODES)…"; for h in $SPARK_WORKER_NODES; do S "$h" "systemctl start stackie-spark-worker" || true; done

    if want grafana; then
        log "grafana ($COORD_NODE)…"; S "$COORD_NODE" "systemctl start grafana-server" || true
    fi
    log "started ($PROFILE). verify with: bash cluster/bringup.sh status"
}

stop_all() {
    log "grafana…"; S "$COORD_NODE" "systemctl stop grafana-server" || true
    log "gravitino…"; S "$COORD_NODE" "systemctl stop stackie-gravitino" || true
    log "spark workers…"; for h in $SPARK_WORKER_NODES; do S "$h" "systemctl stop stackie-spark-worker" || true; done
    log "spark master…"; S "$COORD_NODE" "systemctl stop stackie-spark-master" || true
    log "doris BE…"; for h in $BE_NODES; do S "$h" "systemctl stop doris-be" || true; done
    log "doris FE…"; S "$COORD_NODE" "systemctl stop doris-fe" || true
    log "kafka…"; for h in $KAFKA_NODES; do S "$h" "systemctl stop kafka" || true; done
    log "stopped (chrony left running; platform RustFS untouched)."
}

status_all() {
    # All our services are systemd-managed now — ask systemd directly per node.
    for h in $NODES; do
        echo "── $h ──"
        S "$h" 'for u in kafka doris-fe doris-be stackie-spark-master stackie-spark-worker stackie-gravitino grafana-server; do
                   a=$(systemctl is-active "$u" 2>/dev/null); [ "$a" = unknown ] && continue
                   [ "$a" = inactive ] && [ ! -e "/etc/systemd/system/$u.service" ] && continue
                   printf "  %-26s %s\n" "$u" "${a:-?}"; done'
    done
    echo "── gravitino ──"
    code=$(S "$COORD_NODE" "curl -s -o /dev/null -w '%{http_code}' http://localhost:9181/iceberg/v1/config" 2>/dev/null || echo 000)
    echo "  stackie-gravitino ($COORD_NODE:9181/iceberg/)  http=$code  $([ "$code" = 200 ] && echo UP || echo DOWN)"
    echo "── endpoints (via stackie1 alias -> $COORD_NODE) ──"
    echo "  kafka:   stackie1:9092   doris-fe(mysql): stackie1:$DORIS_FE_QUERY_PORT  doris-fe(http): stackie1:$DORIS_FE_HTTP_PORT"
    echo "  spark:   stackie1:$SPARK_MASTER_WEBUI_PORT  s3(platform rustfs): $S3_ENDPOINT  grafana: stackie1:$GRAFANA_PORT"
    echo "  iceberg-rest (gravitino): stackie1:9181/iceberg/"
}

case "$ACTION" in
    start)  start_profile ;;
    stop)   stop_all ;;
    status) status_all ;;
    *) echo "usage: $0 {start [all|lambda|lakehouse]|stop|status}"; exit 1 ;;
esac
