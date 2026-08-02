#!/usr/bin/env bash
# install_metabase.sh — install Metabase (the BI front end over Doris) on a bd
# node, backed by a local PostgreSQL 16 application database.
#
# Migrated off stackie3 on 2026-08-02. Two things about the old install are
# deliberately NOT reproduced here:
#   * it logged with `StandardOutput=append:` and no rotation, so metabase.log
#     grew to 1.2 GB, filled the disk and crash-stopped the Postgres app DB
#     ("No space left on device") -> this unit logs to journald;
#   * it ran unbounded on a node it shared with Doris -> JAVA_OPTS caps the heap
#     at 2g so it cannot squeeze the co-resident doris-be (mem_limit 7G).
#
#   bash cluster/install_metabase.sh              # java 21 + PG 16 + jar + unit
#   bash cluster/install_metabase.sh restore <dump>   # load an app-DB dump
#   bash cluster/install_metabase.sh start|stop|status
#
# Run from a host with root SSH to the target node. The app DB dump comes from
# the old host with:  pg_dump -Fc -f <file> metabaseappdb
#
# Data sources live inside the app DB; after a restore, repoint them at the bd
# Doris FE (10.1.11.6:9030, mysql driver) — see `repoint` below.

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

HOST="${METABASE_HOST:-bd-6}"          # roomiest disk of the bd nodes
VERSION="${METABASE_VERSION:-v0.62.1}" # pin: a newer jar migrates the app DB schema
MB_HOME=/home/hpcc/stackie/metabase
PORT=4000
DL="https://downloads.metabase.com/$VERSION/metabase.jar"
JAVA21=/usr/lib/jvm/java-21-openjdk-amd64
APPDB=metabaseappdb
APPUSER=stackie

S() { ssh -o BatchMode=yes -o ConnectTimeout=10 "root@$HOST" "$@"; }
log() { echo "[metabase] $*"; }

install_deps() {
    # Metabase 0.62 is built for Java 21; bd ships 17 (used by Doris/Spark) —
    # install 21 alongside without touching the default alternative.
    S "test -x $JAVA21/bin/java" || {
        log "installing openjdk-21…"
        S "DEBIAN_FRONTEND=noninteractive apt-get install -y openjdk-21-jre-headless" >/dev/null \
            || { log "java 21 install FAILED"; return 1; }
    }
    # PostgreSQL 16 from PGDG: jammy ships 14, and the app DB dump comes from a
    # 16 cluster on stackie3.
    S "pg_lsclusters 2>/dev/null | grep -q '^16 '" || {
        log "installing postgresql-16 from PGDG…"
        S "install -d /usr/share/postgresql-common/pgdg && \
           curl -sSL -o /usr/share/postgresql-common/pgdg/apt.postgresql.org.asc \
                https://www.postgresql.org/media/keys/ACCC4CF8.asc && \
           echo 'deb [signed-by=/usr/share/postgresql-common/pgdg/apt.postgresql.org.asc] \
https://apt.postgresql.org/pub/repos/apt \$(lsb_release -cs)-pgdg main' > /etc/apt/sources.list.d/pgdg.list && \
           apt-get update -o Dir::Etc::sourcelist=/etc/apt/sources.list.d/pgdg.list \
                          -o Dir::Etc::sourceparts=/dev/null -o APT::Get::List-Cleanup=0 && \
           DEBIAN_FRONTEND=noninteractive apt-get install -y postgresql-16 postgresql-client-16" >/dev/null \
            || { log "postgresql-16 install FAILED"; return 1; }
    }
    S "systemctl enable --now postgresql >/dev/null 2>&1; true"
}

create_appdb() {
    S "su - postgres -c \"psql -tAc \\\"select 1 from pg_roles where rolname='$APPUSER'\\\"\" | grep -q 1" || {
        log "creating role $APPUSER"
        S "su - postgres -c \"psql -c \\\"CREATE ROLE $APPUSER LOGIN PASSWORD '$STACKIE_PASS'\\\"\"" >/dev/null
    }
    S "su - postgres -c \"psql -tAc \\\"select 1 from pg_database where datname='$APPDB'\\\"\" | grep -q 1" || {
        log "creating database $APPDB"
        S "su - postgres -c \"psql -c 'CREATE DATABASE $APPDB OWNER $APPUSER'\"" >/dev/null
    }
}

install() {
    install_deps || return 1
    create_appdb
    S "mkdir -p $MB_HOME/plugins"
    S "test -s $MB_HOME/metabase.jar" || {
        log "downloading metabase $VERSION (~600 MB)…"
        S "curl -sSL -o $MB_HOME/metabase.jar '$DL'" || { log "jar download FAILED"; return 1; }
    }
    S "chown -R $SVC_USER:$SVC_USER $MB_HOME"
    scp -q cluster/stackie-metabase.service "root@$HOST:/etc/systemd/system/stackie-metabase.service" \
        || { log "unit copy FAILED"; return 1; }
    S "systemctl daemon-reload && systemctl enable stackie-metabase" >/dev/null
    log "installed on $HOST. start with: bash cluster/install_metabase.sh start"
}

# Load an app DB dump taken with `pg_dump -Fc` on the previous host.
restore() {
    local dump="${1:?usage: $0 restore <local-or-remote-dump>}"
    [ -f "$dump" ] && { scp -q "$dump" "root@$HOST:$MB_HOME/appdb.dump"; dump="$MB_HOME/appdb.dump"; }
    log "restoring $dump into $APPDB…"
    S "systemctl stop stackie-metabase 2>/dev/null; true"
    S "su - postgres -c \"pg_restore --no-owner --role=$APPUSER -d $APPDB '$dump'\"" \
        || log "pg_restore reported errors (often harmless: pre-existing objects)"
    S "su - postgres -c \"psql -d $APPDB -tAc 'select count(*) from report_card'\"" \
        | sed 's/^/[metabase] questions restored: /'
}

# Point every non-sample data source at the bd Doris FE. Details are plaintext
# JSON (no MB_ENCRYPTION_SECRET_KEY is set), so this is a straight rewrite.
repoint() {
    S "su - postgres -c \"psql -d $APPDB -c \\\"
        update metabase_database
           set details = jsonb_set(details::jsonb, '{host}', '\\\\\\\"$BD2_IP\\\\\\\"')::text
         where engine='mysql'\\\"\"" \
        && log "repointed mysql data sources -> $BD2_IP:$DORIS_FE_QUERY_PORT"
}

start()  { log "starting…"; S "systemctl start stackie-metabase"; }
stop()   { log "stopping…"; S "systemctl stop stackie-metabase"; }
status() {
    local code; code=$(S "curl -s -o /dev/null -w '%{http_code}' http://localhost:$PORT/api/health" 2>/dev/null || echo 000)
    echo "  metabase ($HOST:$PORT)  http=$code  $([ "$code" = 200 ] && echo UP || echo DOWN)"
}

case "${1:-install}" in
    install|"") install ;;
    restore) shift; restore "$@" ;;
    repoint) repoint ;;
    start)  start ;;
    stop)   stop ;;
    status) status ;;
    *) echo "usage: $0 {install|restore <dump>|repoint|start|stop|status}"; exit 1 ;;
esac
