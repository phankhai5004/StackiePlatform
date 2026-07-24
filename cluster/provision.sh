#!/usr/bin/env bash
# provision.sh — render cluster/templates/* from cluster/cluster.env and push the
# per-node service configs to bd-1..bd-6 over SSH (as root).
#
# The bd nodes are a SHARED HPCC data-platform: we do NOT rename hosts (that would
# break the platform's k8s/kubelet) and we do NOT install RustFS (the platform's
# runs on :9000). Real hostnames are bd-*; stackie1/2/3 are added as /etc/hosts
# aliases so app code keeps resolving. Services run as the 'hpcc' user under
# /home/hpcc/stackie; config files are written there and chowned to hpcc.
#
# Roles come from cluster.env (COORD_NODE / BE_NODES / KAFKA_NODES / CHRONY_SERVER
# / SPARK_WORKER_NODES), so nothing here hardcodes a node count.
#
# Usage:
#   bash cluster/provision.sh --dry-run     # render to cluster/rendered/<host>/, push nothing
#   bash cluster/provision.sh               # render AND push to the nodes (needs root SSH)
#
# After provisioning a fresh cluster, run the one-time bootstrap (docs/migration/),
# then `bash cluster/bringup.sh start`.

set -euo pipefail
cd "$(dirname "$0")/.."

DRY_RUN=0
[[ "${1:-}" == "--dry-run" ]] && DRY_RUN=1

# shellcheck disable=SC1091
source cluster/cluster.env

SSH="ssh -o BatchMode=yes -o ConnectTimeout=8"
log() { echo "[provision] $*"; }
die() { echo "[provision] ERROR: $*" >&2; exit 1; }

# ip_of bd-N -> $BDN_IP
ip_of() {
    local n="${1#bd-}" var="BD${1#bd-}_IP"
    var="BD${n}_IP"
    [[ -n "${!var:-}" ]] || die "no IP for $1 (expected $var in cluster.env)"
    echo "${!var}"
}

# in_list <item> <space-separated-list>
in_list() { local x="$1"; shift; local i; for i in $1; do [[ "$i" == "$x" ]] && return 0; done; return 1; }

# kafka_id <host> -> 1-based position within KAFKA_NODES (node.id), or empty if not a broker
kafka_id() {
    local h="$1" i=0 n
    for n in $KAFKA_NODES; do i=$((i+1)); [[ "$n" == "$h" ]] && { echo "$i"; return 0; }; done
    return 0   # not a broker: empty output, success (must not trip set -e in `kid=$(...)`)
}

# build "1@bd-1:9093,2@bd-2:9093,3@bd-3:9093" from KAFKA_NODES
quorum_voters() {
    local i=0 n out=""
    for n in $KAFKA_NODES; do i=$((i+1)); out+="${out:+,}${i}@${n}:9093"; done
    echo "$out"
}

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

# emit <host> <dest>  (content on stdin) → write file on the node as root, chown to
# hpcc for /home/hpcc paths; or to the rendered/ tree in dry-run.
emit() {
    local host="$1" dest="$2" content
    content="$(cat)"
    if [[ $DRY_RUN -eq 1 ]]; then
        local dir="cluster/rendered/$host"; mkdir -p "$dir"
        printf '%s\n' "$content" > "$dir/${dest//\//_}"
        echo "[dry] $host:$dest"
    else
        local parent; parent="$(dirname "$dest")"
        printf '%s\n' "$content" | $SSH "root@$host" "mkdir -p '$parent' && cat > '$dest' && case '$dest' in /home/hpcc/*) chown -R $SVC_USER:$SVC_USER '$parent';; esac" \
            && echo "[ok]  $host:$dest" || die "push failed: $host:$dest"
    fi
}

# merge_hosts <host>  (block on stdin) → replace the managed /etc/hosts block (root).
merge_hosts() {
    local host="$1" block; block="$(cat)"
    if [[ $DRY_RUN -eq 1 ]]; then
        local dir="cluster/rendered/$host"; mkdir -p "$dir"
        printf '%s\n' "$block" > "$dir/etc_hosts.block"
        echo "[dry] $host:/etc/hosts (block)"
    else
        $SSH "root@$host" "sed -i '/# >>> stackie cluster/,/# <<< stackie cluster/d' /etc/hosts"
        printf '%s\n' "$block" | $SSH "root@$host" "cat >> /etc/hosts"
        echo "[ok]  $host:/etc/hosts (block)"
    fi
}

log "mode: $([[ $DRY_RUN -eq 1 ]] && echo DRY-RUN || echo PUSH)  nodes: $NODES"
[[ $DRY_RUN -eq 1 ]] && rm -rf cluster/rendered

CHRONY_ALLOW=""
for h in $NODES; do CHRONY_ALLOW+="allow $(ip_of "$h")"$'\n'; done

QUORUM_VOTERS="$(quorum_voters)"

HOSTS_BLOCK="$(render cluster/templates/hosts.tmpl \
    BD1_IP="$BD1_IP" BD2_IP="$BD2_IP" BD3_IP="$BD3_IP" \
    BD4_IP="$BD4_IP" BD5_IP="$BD5_IP" BD6_IP="$BD6_IP")"

# Spark workers file (generated from SPARK_WORKER_NODES)
SPARK_WORKERS="$(printf '%s\n' $SPARK_WORKER_NODES)"

for h in $NODES; do
    ip="$(ip_of "$h")"
    log "── $h (ip=$ip) ──"

    # /etc/hosts alias block (NO hostnamectl — must not rename shared k8s nodes)
    printf '%s\n' "$HOSTS_BLOCK" | merge_hosts "$h"

    # Kafka (broker nodes only)
    kid="$(kafka_id "$h")"
    if [[ -n "$kid" ]]; then
        render cluster/templates/kafka/server_combined.properties.tmpl \
            NODE_ID="$kid" ADVERTISED_IP="$ip" KAFKA_DATA_DIR="$KAFKA_DATA_DIR" \
            QUORUM_VOTERS="$QUORUM_VOTERS" \
            | emit "$h" "$KAFKA_HOME/config/$KAFKA_CONFIG"
    fi

    # Spark (every node; role decided by master host + workers file)
    render cluster/templates/spark/spark-env.sh.tmpl \
        SPARK_HOME="$SPARK_HOME" SPARK_WORKER_CORES="$SPARK_WORKER_CORES" \
        SPARK_WORKER_MEMORY="$SPARK_WORKER_MEMORY" | emit "$h" "$SPARK_HOME/conf/spark-env.sh"
    render cluster/templates/spark/spark-defaults.conf.tmpl \
        SPARK_HOME="$SPARK_HOME" S3_SECRET="$S3_SECRET" \
        | emit "$h" "$SPARK_HOME/conf/spark-defaults.conf"
    printf '%s\n' "$SPARK_WORKERS" | emit "$h" "$SPARK_HOME/conf/workers"

    # Doris: FE on COORD_NODE, BE on BE_NODES
    if [[ "$h" == "$COORD_NODE" ]]; then
        render cluster/templates/doris/fe.conf.tmpl FE_PRIORITY_NETWORK="$ip/32" \
            | emit "$h" "$DORIS_HOME/fe/conf/fe.conf"
    fi
    if in_list "$h" "$BE_NODES"; then
        render cluster/templates/doris/be.conf.tmpl \
            BE_PRIORITY_NETWORK="$ip/32" DORIS_BE_MEM_LIMIT="$DORIS_BE_MEM_LIMIT" \
            BE_STORAGE="$DORIS_HOME/be/storage" \
            | emit "$h" "$DORIS_HOME/be/conf/be.conf"
    fi

    # chrony: server on CHRONY_SERVER, client elsewhere. Skipped when USE_CHRONY=0
    # (e.g. bd already has systemd-timesyncd) so we never overwrite the platform's
    # time config.
    if [[ "${USE_CHRONY:-1}" == "1" ]]; then
        if [[ "$h" == "$CHRONY_SERVER" ]]; then
            render cluster/templates/chrony/server.conf.tmpl CHRONY_ALLOW="$CHRONY_ALLOW" \
                | emit "$h" "/etc/chrony/chrony.conf"
        else
            render cluster/templates/chrony/client.conf.tmpl CHRONY_SERVER="$CHRONY_SERVER" \
                | emit "$h" "/etc/chrony/chrony.conf"
        fi
    fi
done

log "done. $([[ $DRY_RUN -eq 1 ]] && echo 'rendered → cluster/rendered/ (pushed nothing)' || echo 'configs pushed. Next: one-time bootstrap (docs/migration/), then cluster/bringup.sh start')"
