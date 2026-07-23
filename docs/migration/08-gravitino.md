# 08 - Gravitino 1.2.1 (Iceberg REST catalog) + lakehouse jars

**Role:** the lakehouse catalog for the platform benchmark. A standalone Apache
Gravitino **Iceberg REST** service on stackie1:9181, backed by a MariaDB metadata
store, with table data on RustFS via S3FileIO. Spark and Flink point their
Iceberg `type=rest` clients at it.

**Nodes:** Gravitino service on **stackie1**; connector jars on all three.
**Version:** 1.2.1.
**Dependencies:** Java 17; MariaDB (metadata backend); RustFS (warehouse
`s3://stackie/lakehouse/iceberg`); Spark/Flink installed (they consume the
catalog).

This service already has a from-scratch installer -
`cluster/install_gravitino.sh` - so this doc mostly points at it.

## Step 1 - MariaDB backend (one-time)

The Iceberg JDBC catalog needs a real SQL backend (H2 caused recurring HTTP 500s
on schema-altering calls). Provision MariaDB on stackie1:

```bash
apt-get install -y mariadb-server
systemctl enable --now mariadb
mysql -e "CREATE DATABASE gravitino_iceberg CHARACTER SET utf8mb4;
          CREATE USER 'gravitino'@'localhost'   IDENTIFIED BY '<SHARED_PASSWORD>';
          CREATE USER 'gravitino'@'127.0.0.1'   IDENTIFIED BY '<SHARED_PASSWORD>';
          GRANT ALL ON gravitino_iceberg.* TO 'gravitino'@'localhost';
          GRANT ALL ON gravitino_iceberg.* TO 'gravitino'@'127.0.0.1';
          FLUSH PRIVILEGES;"
```

## Step 2 - install Gravitino

```bash
bash cluster/install_gravitino.sh          # download + configure (idempotent)
```

This downloads `gravitino-iceberg-rest-server-1.2.1-bin.tar.gz` (GitHub, Apache
mirror fallback) to `/opt/gravitino`, adds `iceberg-aws-bundle-1.11.0.jar` and
`mysql-connector-j-8.4.0.jar` to `libs/`, and writes
`conf/gravitino-iceberg-rest-server.conf`:

- `httpPort = 9181` (deliberately not 9001 - RustFS console owns 9001)
- `catalog-backend = jdbc`, `uri = jdbc:mysql://localhost:3306/gravitino_iceberg`
- `warehouse = s3://stackie/lakehouse/iceberg`
- `io-impl = S3FileIO`, `s3-endpoint = http://stackie1:9000`, path-style,
  key `stackie` / secret `<SHARED_PASSWORD>`

The DB name/user/host are overridable via `MYSQL_DB`/`MYSQL_USER`/`MYSQL_HOST`
env vars; the password comes from `STACKIE_PASS` in `cluster.env`.

## Step 3 - lakehouse connector jars

Stage the Iceberg runtime + S3 jars on Spark and Flink (also used by
`05-spark.md` / `06-flink.md`):

```bash
bash cluster/stage_lakehouse.sh
bash cluster/stage_lakehouse.sh --check
```

## Start / stop / status

Gravitino is script-managed (no systemd unit). `bringup.sh` drives it for the
`lakehouse` and `all` profiles:

```bash
bash cluster/install_gravitino.sh start
bash cluster/install_gravitino.sh status   # curls .../iceberg/v1/config -> 200 = UP
bash cluster/install_gravitino.sh stop
```

## Verify

```bash
curl -s -o /dev/null -w '%{http_code}\n' http://stackie1:9181/iceberg/v1/config   # 200
ss -ltn | grep :9181
# from Spark, the catalog is 'iceberg' (spark-defaults sets type=rest -> :9181):
uv run python -c "from stackie.utils import get_spark; s=get_spark('ice'); s.sql('SHOW NAMESPACES IN iceberg').show()"
```

## Pitfalls

- **Port 9181, never 9001** - RustFS console binds 9001 on every node.
- **MariaDB must be provisioned first** or the REST server fails to initialize its
  JDBC catalog. `jdbc-initialize = true` creates the tables on first start.
- Data lives on RustFS - if S3FileIO can't reach `stackie1:9000` (creds/endpoint),
  table writes fail even though the catalog answers.
