#!/usr/bin/env bash
# install_gravitino.sh — install the standalone Apache Gravitino Iceberg REST
# catalog service on stackie1 (port 9181), backed by a MariaDB/MySQL metadata
# store, with data on RustFS via S3FileIO. This is the lakehouse catalog the
# Spark/Flink Iceberg `type=rest` clients point at (see spark-defaults.conf.tmpl).
#
# Backend = MySQL (was H2): Iceberg 1.10.x JdbcCatalog.updateSchemaIfRequired runs
# an ALTER that H2's MVStore could not apply (recurring HTTP 500), so the catalog
# backend was moved to MariaDB. Provision once:
#   apt-get install -y mariadb-server && systemctl enable --now mariadb
#   mysql -e "CREATE DATABASE gravitino_iceberg CHARACTER SET utf8mb4;
#             CREATE USER 'gravitino'@'localhost' IDENTIFIED BY '<pw>';
#             CREATE USER 'gravitino'@'127.0.0.1' IDENTIFIED BY '<pw>';
#             GRANT ALL ON gravitino_iceberg.* TO 'gravitino'@'localhost';
#             GRANT ALL ON gravitino_iceberg.* TO 'gravitino'@'127.0.0.1'; FLUSH PRIVILEGES;"
#
#   bash cluster/install_gravitino.sh            # download + configure (idempotent)
#   bash cluster/install_gravitino.sh start|stop|status
#
# Run from a host with root SSH to stackie1. Needs Java 17 (have). If the REST
# service rejects a property on start, adjust write_conf() and re-push — the
# bringup/status ping (curl .../iceberg/v1/config -> 200) is the gate.

set -uo pipefail
cd "$(dirname "$0")/.."
# shellcheck disable=SC1091
source cluster/cluster.env

VERSION=1.2.1
GHOME=/opt/gravitino
PORT=9181   # NOT 9001 — RustFS console binds :9001 on every node
WAREHOUSE="s3://$S3_BUCKET/lakehouse/iceberg"
TARBALL="gravitino-iceberg-rest-server-$VERSION-bin.tar.gz"
EXTRACTED="gravitino-iceberg-rest-server-$VERSION-bin"
DL_GITHUB="https://github.com/apache/gravitino/releases/download/v$VERSION/$TARBALL"
DL_APACHE="https://downloads.apache.org/gravitino/$VERSION/$TARBALL"
ICEBERG_AWS_BUNDLE="https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.11.0/iceberg-aws-bundle-1.11.0.jar"
MYSQL_CONNECTOR="https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar"
REST_SH="$GHOME/bin/gravitino-iceberg-rest-server.sh"

# MariaDB/MySQL catalog backend (provision per the header comment).
MYSQL_HOST="${MYSQL_HOST:-localhost}"
MYSQL_PORT="${MYSQL_PORT:-3306}"
MYSQL_DB="${MYSQL_DB:-gravitino_iceberg}"
MYSQL_USER="${MYSQL_USER:-gravitino}"

S() { ssh -o BatchMode=yes -o ConnectTimeout=10 stackie1 "$@"; }
log() { echo "[gravitino] $*"; }

write_conf() {
    # Iceberg REST service config: MySQL/MariaDB jdbc backend + S3FileIO to RustFS.
    S "cat > $GHOME/conf/gravitino-iceberg-rest-server.conf" <<EOF
gravitino.iceberg-rest.shutdown-timeout = 3000
gravitino.iceberg-rest.httpPort = $PORT
gravitino.iceberg-rest.catalog-backend = jdbc
gravitino.iceberg-rest.uri = jdbc:mysql://$MYSQL_HOST:$MYSQL_PORT/$MYSQL_DB
gravitino.iceberg-rest.jdbc-driver = com.mysql.cj.jdbc.Driver
gravitino.iceberg-rest.jdbc-user = $MYSQL_USER
gravitino.iceberg-rest.jdbc-password = $STACKIE_PASS
gravitino.iceberg-rest.jdbc-initialize = true
gravitino.iceberg-rest.warehouse = $WAREHOUSE
gravitino.iceberg-rest.io-impl = org.apache.iceberg.aws.s3.S3FileIO
gravitino.iceberg-rest.s3-endpoint = http://$S3_ENDPOINT
gravitino.iceberg-rest.s3-access-key-id = $S3_ACCESS_KEY
gravitino.iceberg-rest.s3-secret-access-key = $STACKIE_PASS
gravitino.iceberg-rest.s3-path-style-access = true
gravitino.iceberg-rest.s3-region = us-east-1
EOF
    log "wrote conf (port $PORT, warehouse $WAREHOUSE)"
}

install() {
    if S "test -x $REST_SH"; then
        log "already installed at $GHOME"
    else
        log "downloading $TARBALL…"
        S "cd /opt && { curl -fsSL '$DL_GITHUB' -o '$TARBALL' || curl -fsSL '$DL_APACHE' -o '$TARBALL'; }" \
            || { log "download FAILED"; return 1; }
        S "cd /opt && tar xzf '$TARBALL' && rm -rf $GHOME && mv '$EXTRACTED' $GHOME && rm -f '$TARBALL'"
    fi
    S "mkdir -p $GHOME/data"
    # iceberg-aws-bundle (s3:// + S3FileIO) and H2 driver on the REST classpath.
    S "ls $GHOME/libs/iceberg-aws-bundle-*.jar >/dev/null 2>&1 \
        || curl -fsSL '$ICEBERG_AWS_BUNDLE' -o $GHOME/libs/iceberg-aws-bundle-1.11.0.jar" || log "WARN aws-bundle"
    S "ls $GHOME/libs/mysql-connector-j-*.jar >/dev/null 2>&1 \
        || curl -fsSL '$MYSQL_CONNECTOR' -o $GHOME/libs/mysql-connector-j-8.4.0.jar" || log "WARN mysql-connector"
    write_conf
    log "installed. start with: bash cluster/install_gravitino.sh start"
}

start()  { log "starting Iceberg REST service…"; S "bash $REST_SH start" || true; }
stop()   { log "stopping Iceberg REST service…"; S "bash $REST_SH stop"  || true; }
status() {
    local code; code=$(S "curl -s -o /dev/null -w '%{http_code}' http://localhost:$PORT/iceberg/v1/config" 2>/dev/null || echo 000)
    echo "  gravitino iceberg-rest (stackie1:$PORT/iceberg/)  http=$code  $([ "$code" = 200 ] && echo UP || echo DOWN)"
}

case "${1:-install}" in
    install|"") install ;;
    start)  start ;;
    stop)   stop ;;
    status) status ;;
    *) echo "usage: $0 {install|start|stop|status}"; exit 1 ;;
esac
