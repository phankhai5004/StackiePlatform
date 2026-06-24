#!/usr/bin/env bash
# provision.sh — render cluster/templates/* from cluster/cluster.env and push the
# per-node service configs to stackie1/2/3 over SSH.
#
# Run this from a host with root SSH access to all three nodes (e.g. stackie1).
# Hostnames stay stackie1/2/3; only the IPs in cluster.env change between
# clusters, so no application code is touched.
#
# Usage:
#   bash cluster/provision.sh --dry-run     # render to cluster/rendered/<host>/, push nothing
#   bash cluster/provision.sh               # render AND push to the nodes
#
# After provisioning a fresh cluster, run the one-time bootstrap steps documented
# in docs/CLUSTER.md (kafka-storage format, Doris ADD BACKEND, topic + table
# creation), then `bash cluster/bringup.sh start`.

set -euo pipefail
cd "$(dirname "$0")/.."

DRY_RUN=0
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN=1

# shellcheck disable=SC1091
source cluster/cluster.env

log() { echo "[provision] $*"; }
die() { echo "[provision] ERROR: $*" >&2; exit 1; }

ip_of() {
    case "$1" in
        stackie1) echo "$STACKIE1_IP" ;;
        stackie2) echo "$STACKIE2_IP" ;;
        stackie3) echo "$STACKIE3_IP" ;;
        *) die "unknown host $1" ;;
    esac
}
id_of() { case "$1" in stackie1) echo 1;; stackie2) echo 2;; stackie3) echo 3;; esac; }

# render <template> KEY=VAL ...  → fills @@KEY@@ placeholders, prints to stdout.
render() {
    local tmpl="$1"; shift
    [[ -f "$tmpl" ]] || die "missing template $tmpl"
    local out pair k v
    out="$(cat "$tmpl")"
    for pair in "$@"; do
        k="${pair%%=*}"; v="${pair#*=}"
        out="${out//@@${k}@@/$v}"
    done
    printf '%s\n' "$out"
}

# emit <host> <dest>  (content on stdin) → write file on the node, or to the
# rendered/ tree in dry-run.
emit() {
    local host="$1" dest="$2" content
    content="$(cat)"
    if [[ $DRY_RUN -eq 1 ]]; then
        local dir="cluster/rendered/$host"; mkdir -p "$dir"
        printf '%s\n' "$content" > "$dir/${dest//\//_}"
        echo "[dry] $host:$dest"
    else
        printf '%s\n' "$content" | ssh -o BatchMode=yes -o ConnectTimeout=8 "$host" "cat > '$dest'" \
            && echo "[ok]  $host:$dest" || die "push failed: $host:$dest"
    fi
}

# merge_hosts <host>  (block on stdin) → replace the managed /etc/hosts block.
merge_hosts() {
    local host="$1" block; block="$(cat)"
    if [[ $DRY_RUN -eq 1 ]]; then
        local dir="cluster/rendered/$host"; mkdir -p "$dir"
        printf '%s\n' "$block" > "$dir/etc_hosts.block"
        echo "[dry] $host:/etc/hosts (block)"
    else
        ssh -o BatchMode=yes -o ConnectTimeout=8 "$host" \
            "sed -i '/# >>> stackie cluster/,/# <<< stackie cluster/d' /etc/hosts"
        printf '%s\n' "$block" | ssh -o BatchMode=yes "$host" "cat >> /etc/hosts"
        echo "[ok]  $host:/etc/hosts (block)"
    fi
}

log "mode: $([[ $DRY_RUN -eq 1 ]] && echo DRY-RUN || echo PUSH)  nodes: $NODES"
[[ $DRY_RUN -eq 1 ]] && rm -rf cluster/rendered

CHRONY_ALLOW="allow $STACKIE1_IP
allow $STACKIE2_IP
allow $STACKIE3_IP"

HOSTS_BLOCK="$(render cluster/templates/hosts.tmpl \
    STACKIE1_IP="$STACKIE1_IP" STACKIE2_IP="$STACKIE2_IP" STACKIE3_IP="$STACKIE3_IP")"

for h in $NODES; do
    ip="$(ip_of "$h")"; nid="$(id_of "$h")"
    log "── $h (id=$nid ip=$ip) ──"

    # /etc/hosts + OS hostname (the alias model needs both)
    printf '%s\n' "$HOSTS_BLOCK" | merge_hosts "$h"
    if [[ $DRY_RUN -eq 0 ]]; then
        ssh -o BatchMode=yes -o ConnectTimeout=8 "$h" "hostnamectl set-hostname $h" \
            && echo "[ok]  $h:hostname=$h" || log "WARN: could not set hostname on $h"
    fi

    # Kafka (every node)
    render cluster/templates/kafka/server_combined.properties.tmpl \
        NODE_ID="$nid" ADVERTISED_IP="$ip" KAFKA_DATA_DIR="$KAFKA_DATA_DIR" \
        | emit "$h" "$KAFKA_HOME/config/$KAFKA_CONFIG"

    # Spark (every node; role decided by master host + workers file)
    render cluster/templates/spark/spark-env.sh.tmpl | emit "$h" "$SPARK_HOME/conf/spark-env.sh"
    render cluster/templates/spark/spark-defaults.conf.tmpl STACKIE_PASS="$STACKIE_PASS" \
        | emit "$h" "$SPARK_HOME/conf/spark-defaults.conf"
    cat cluster/templates/spark/workers | emit "$h" "$SPARK_HOME/conf/workers"

    # Flink (every node)
    render cluster/templates/flink/config.yaml.tmpl FLINK_SLOTS="$FLINK_SLOTS" \
        STACKIE_PASS="$STACKIE_PASS" | emit "$h" "$FLINK_HOME/conf/config.yaml"
    cat cluster/templates/flink/masters | emit "$h" "$FLINK_HOME/conf/masters"
    cat cluster/templates/flink/workers | emit "$h" "$FLINK_HOME/conf/workers"

    # Doris: FE on stackie1, BE on stackie2/3
    if [[ "$h" == "stackie1" ]]; then
        render cluster/templates/doris/fe.conf.tmpl FE_PRIORITY_NETWORK="$ip/32" \
            | emit "$h" "$DORIS_HOME/fe/conf/fe.conf"
    else
        render cluster/templates/doris/be.conf.tmpl \
            BE_PRIORITY_NETWORK="$ip/32" DORIS_BE_MEM_LIMIT="$DORIS_BE_MEM_LIMIT" \
            | emit "$h" "$DORIS_HOME/be/conf/be.conf"
    fi

    # chrony: server on stackie1, client on stackie2/3
    if [[ "$h" == "stackie1" ]]; then
        render cluster/templates/chrony/server.conf.tmpl CHRONY_ALLOW="$CHRONY_ALLOW" \
            | emit "$h" "/etc/chrony/chrony.conf"
    else
        cat cluster/templates/chrony/client.conf | emit "$h" "/etc/chrony/chrony.conf"
    fi
done

log "done. $([[ $DRY_RUN -eq 1 ]] && echo 'rendered → cluster/rendered/ (pushed nothing)' || echo 'configs pushed. Next: one-time bootstrap (docs/CLUSTER.md), then cluster/bringup.sh start')"
