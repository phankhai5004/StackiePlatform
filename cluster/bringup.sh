#!/usr/bin/env bash
# bringup.sh — start/stop/status the cluster services in dependency order.
# Run from a host with root SSH access to all nodes (e.g. stackie1).
#
#   bash cluster/bringup.sh start    # chrony → kafka → doris → spark → flink → rustfs → grafana
#   bash cluster/bringup.sh stop     # reverse order
#   bash cluster/bringup.sh status
#
# Assumes provision.sh has already pushed configs and the one-time bootstrap
# (kafka-storage format, Doris ADD BACKEND, topics/tables) is done — see
# docs/CLUSTER.md. Data-plane services (kafka/doris/spark/flink) use their bundled
# scripts (proven in bench/run.sh); chrony/rustfs/grafana use systemd units.

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

ACTION="${1:-status}"
S() { ssh -o BatchMode=yes -o ConnectTimeout=8 "$1" "${@:2}"; }   # S <host> <cmd...>
log() { echo "[bringup] $*"; }

start_all() {
    log "chrony…";  for h in $NODES; do S "$h" "systemctl restart chrony" || true; done

    log "kafka (all brokers)…"
    for h in $NODES; do S "$h" "$KAFKA_HOME/bin/kafka-server-start.sh -daemon $KAFKA_HOME/config/$KAFKA_CONFIG"; done

    log "doris FE (stackie1)…"; S stackie1 "$DORIS_HOME/fe/bin/start_fe.sh --daemon" || true
    sleep 10
    log "doris BE (stackie2/3)…"
    for h in stackie2 stackie3; do S "$h" "$DORIS_HOME/be/bin/start_be.sh --daemon" || true; done

    log "spark (master+workers from stackie1)…"
    S stackie1 "$SPARK_HOME/sbin/start-master.sh && $SPARK_HOME/sbin/start-workers.sh" || true

    log "flink (JM+TMs from stackie1)…"; S stackie1 "$FLINK_HOME/bin/start-cluster.sh" || true

    log "rustfs…";  S stackie1 "systemctl start rustfs" || true
    log "grafana…"; S stackie1 "systemctl start grafana-server" || true
    log "started. verify with: bash cluster/bringup.sh status"
}

stop_all() {
    log "grafana / rustfs…"; S stackie1 "systemctl stop grafana-server; systemctl stop rustfs" || true
    log "flink…"; S stackie1 "$FLINK_HOME/bin/stop-cluster.sh" || true
    log "spark…"; S stackie1 "$SPARK_HOME/sbin/stop-workers.sh && $SPARK_HOME/sbin/stop-master.sh" || true
    log "doris BE…"; for h in stackie2 stackie3; do S "$h" "$DORIS_HOME/be/bin/stop_be.sh" || true; done
    log "doris FE…"; S stackie1 "$DORIS_HOME/fe/bin/stop_fe.sh" || true
    log "kafka…"; for h in $NODES; do S "$h" "$KAFKA_HOME/bin/kafka-server-stop.sh" || true; done
    log "stopped (chrony left running)."
}

status_all() {
    for h in $NODES; do
        echo "── $h ──"
        S "$h" "for p in 'kafka.Kafka' 'DorisFE' 'DorisBE\\|doris_be\\|palo_be' 'deploy.master.Master' 'deploy.worker.Worker' 'StandaloneSessionClusterEntrypoint' 'TaskManagerRunner' 'rustfs'; do
                   n=\$(pgrep -fc \"\$p\" 2>/dev/null || echo 0); printf '  %-40s %s\n' \"\$p\" \"\$([ \"\$n\" -gt 0 ] && echo up || echo .)\"; done"
    done
    echo "── endpoints ──"
    echo "  kafka:   stackie1:9092   doris-fe(mysql): stackie1:$DORIS_FE_QUERY_PORT  doris-fe(http): stackie1:$DORIS_FE_HTTP_PORT"
    echo "  spark:   stackie1:$SPARK_MASTER_WEBUI_PORT  flink: stackie1:$FLINK_REST_PORT  rustfs: $S3_ENDPOINT  grafana: stackie1:$GRAFANA_PORT"
}

case "$ACTION" in
    start)  start_all ;;
    stop)   stop_all ;;
    status) status_all ;;
    *) echo "usage: $0 {start|stop|status}"; exit 1 ;;
esac
