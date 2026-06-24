#!/usr/bin/env bash
# bringup.sh — start/stop/status the cluster services in dependency order, with a
# per-architecture profile. Run from a host with root SSH access to all nodes.
#
#   bash cluster/bringup.sh start [all|lambda|lakehouse]   # default: all
#   bash cluster/bringup.sh stop                           # stops everything
#   bash cluster/bringup.sh status
#
#   lambda    = chrony, kafka, doris (FE+BE), rustfs, spark, flink   (no gravitino)
#   lakehouse = chrony, kafka, rustfs, gravitino, spark, flink       (no doris)
#   all       = everything above + grafana
#
# Assumes provision.sh pushed configs, stage_lakehouse.sh staged the table-format
# jars, and install_gravitino.sh installed Gravitino. kafka/doris/rustfs/grafana/
# chrony run under systemd; spark/flink use their bundled scripts; gravitino's
# Iceberg REST service is driven via cluster/install_gravitino.sh.

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

ACTION="${1:-status}"
PROFILE="${2:-all}"
S() { ssh -o BatchMode=yes -o ConnectTimeout=8 "$1" "${@:2}"; }   # S <host> <cmd...>
log() { echo "[bringup] $*"; }

want() {  # want <service> — is this service in the current profile?
    case "$1" in
        doris)     [[ "$PROFILE" == lambda || "$PROFILE" == all ]] ;;
        gravitino) [[ "$PROFILE" == lakehouse || "$PROFILE" == all ]] ;;
        grafana)   [[ "$PROFILE" == all ]] ;;
        *)         return 0 ;;   # chrony/kafka/rustfs/spark/flink: always
    esac
}

start_profile() {
    log "profile: $PROFILE"
    log "chrony…";  for h in $NODES; do S "$h" "systemctl restart chrony" || true; done

    log "kafka (all brokers)…"
    for h in $NODES; do S "$h" "systemctl start kafka"; done

    if want doris; then
        log "doris FE (stackie1)…"; S stackie1 "systemctl start doris-fe" || true
        sleep 10
        log "doris BE (stackie2/3)…"
        for h in stackie2 stackie3; do S "$h" "systemctl start doris-be" || true; done
    fi

    log "rustfs…"; S stackie1 "systemctl start rustfs" || true

    if want gravitino; then
        log "gravitino iceberg-rest…"; bash cluster/install_gravitino.sh start || true
    fi

    log "spark (master+workers from stackie1)…"
    S stackie1 "$SPARK_HOME/sbin/start-master.sh && $SPARK_HOME/sbin/start-workers.sh" || true

    log "flink (JM+TMs from stackie1)…"; S stackie1 "$FLINK_HOME/bin/start-cluster.sh" || true

    if want grafana; then
        log "grafana…"; S stackie1 "systemctl start grafana-server" || true
    fi
    log "started ($PROFILE). verify with: bash cluster/bringup.sh status"
}

stop_all() {
    log "grafana / rustfs…"; S stackie1 "systemctl stop grafana-server; systemctl stop rustfs" || true
    log "gravitino…"; bash cluster/install_gravitino.sh stop || true
    log "flink…"; S stackie1 "$FLINK_HOME/bin/stop-cluster.sh" || true
    log "spark…"; S stackie1 "$SPARK_HOME/sbin/stop-workers.sh && $SPARK_HOME/sbin/stop-master.sh" || true
    log "doris BE…"; for h in stackie2 stackie3; do S "$h" "systemctl stop doris-be" || true; done
    log "doris FE…"; S stackie1 "systemctl stop doris-fe" || true
    log "kafka…"; for h in $NODES; do S "$h" "systemctl stop kafka" || true; done
    log "stopped (chrony left running)."
}

status_all() {
    # systemd-managed: ask systemd directly. spark/flink: jps main-class match
    # (jps lists JVM main classes only, so the ssh/grep wrapper never self-matches
    #  the way `pgrep -fc` did). doris_be is C++ → pidof, not jps.
    for h in $NODES; do
        echo "── $h ──"
        S "$h" 'for u in kafka doris-fe doris-be rustfs grafana-server chrony; do
                   a=$(systemctl is-active "$u" 2>/dev/null); printf "  %-34s %s\n" "$u" "${a:-unknown}"; done
                 for c in deploy.master.Master deploy.worker.Worker StandaloneSessionClusterEntrypoint TaskManagerRunner; do
                   n=$(jps -l 2>/dev/null | grep -c "$c"); printf "  %-34s %s\n" "$c" "$([ "$n" -gt 0 ] && echo up || echo .)"; done'
    done
    echo "── gravitino ──"; bash cluster/install_gravitino.sh status || true
    echo "── endpoints ──"
    echo "  kafka:   stackie1:9092   doris-fe(mysql): stackie1:$DORIS_FE_QUERY_PORT  doris-fe(http): stackie1:$DORIS_FE_HTTP_PORT"
    echo "  spark:   stackie1:$SPARK_MASTER_WEBUI_PORT  flink: stackie1:$FLINK_REST_PORT  rustfs: $S3_ENDPOINT  grafana: stackie1:$GRAFANA_PORT"
    echo "  iceberg-rest (gravitino): stackie1:9181/iceberg/"
}

case "$ACTION" in
    start)  start_profile ;;
    stop)   stop_all ;;
    status) status_all ;;
    *) echo "usage: $0 {start [all|lambda|lakehouse]|stop|status}"; exit 1 ;;
esac
