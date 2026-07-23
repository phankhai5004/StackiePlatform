# 05 - Apache Spark 3.5.8 (master + workers)

**Role:** Structured Streaming top-K engine + batch/domain analysis + live demo.
Standalone cluster: master on stackie1, workers on all three nodes.

**Nodes:** master + worker on **stackie1**; worker on **stackie2/3**.
**Version:** 3.5.8, prebuilt for Hadoop 3, Scala 2.12.
**Dependencies:** Java 17; the shared `.venv` (workers run `stackie` package via
the same-path interpreter); connector jars (below); RustFS for S3A.

## Install

Download the Hadoop-3 prebuilt tarball to `/opt/spark` on **every** node:

```bash
cd /opt
curl -fsSLO https://archive.apache.org/dist/spark/spark-3.5.8/spark-3.5.8-bin-hadoop3.tgz
tar xzf spark-3.5.8-bin-hadoop3.tgz
rm -rf /opt/spark && mv spark-3.5.8-bin-hadoop3 /opt/spark
rm -f spark-3.5.8-bin-hadoop3.tgz
mkdir -p /opt/spark/logs/events /opt/spark/pids
chown -R stackie:stackie /opt/spark
cat /opt/spark/RELEASE       # Spark 3.5.8 ... hadoop3 ... scala 2.12
```

## Connector jars

Drop these into `/opt/spark/jars/` on **every** node. The first is Doris; the S3A
pair (+ Iceberg bundle) is staged by `cluster/stage_lakehouse.sh`, which also
handles Flink:

| Jar | Version | Source |
|-----|---------|--------|
| `spark-doris-connector-spark-3.5` | 26.0.0 | `org.apache.doris` |
| `hadoop-aws` | 3.3.4 | `org.apache.hadoop` |
| `aws-java-sdk-bundle` | 1.12.262 | `com.amazonaws` |
| `iceberg-aws-bundle` | 1.11.0 | `org.apache.iceberg` (lakehouse) |

```bash
# S3A + AWS SDK (+ iceberg bundle) on all nodes, from the repo root:
bash cluster/stage_lakehouse.sh
# Doris connector (manual, if not already present):
curl -fsSL "https://repo1.maven.org/maven2/org/apache/doris/spark-doris-connector-spark-3.5/26.0.0/spark-doris-connector-spark-3.5-26.0.0.jar" \
  -o /opt/spark/jars/spark-doris-connector-spark-3.5-26.0.0.jar
```

(On the live cluster these jars are pre-installed, so `utils.py` has the
`spark.jars.packages` line commented out. If the connectors are missing, re-enable
that line or place the jars as above.)

## Config

`provision.sh` renders from `cluster/templates/spark/`:

- `spark-env.sh.tmpl` -> `/opt/spark/conf/spark-env.sh`. Master host `stackie1`,
  master UI 8090, worker UI 8091, `SPARK_DAEMON_MEMORY=512m`, logs/pids dirs. Worker
  sizing branches on the OS hostname: **stackie1 -> 7 cores / 11g**, others ->
  7 cores / 10g. (So `hostnamectl` must be set correctly - `provision.sh` does it.)
- `spark-defaults.conf.tmpl` -> `/opt/spark/conf/spark-defaults.conf`. Master URL,
  Kryo, driver 2c/2g, executor 2c/3g + 512m overhead, shuffle 24, eventLog at
  `/opt/spark/logs/events`, plus the Iceberg REST catalog (Gravitino `stackie1:9181`)
  and S3A-to-RustFS block. Fills `@@STACKIE_PASS@@` = the shared secret.
- `workers` -> `/opt/spark/conf/workers` (lists stackie1/2/3).

## systemd units

Copy to **stackie1** (master + its worker) and to **stackie2/3** (worker only):

- `systemd/spark-master.service` (stackie1)
- `systemd/spark-worker.service` (all three)

> The captured `spark-worker.service` connects to `spark://stackie1:7077` (the
> live cluster hard-coded stackie1's raw IP there; the hostname alias is preferred
> for portability). Both units are Type=forking, run as `stackie`, use the sbin
> start/stop scripts.

```bash
cp docs/migration/systemd/spark-master.service /etc/systemd/system/   # stackie1
cp docs/migration/systemd/spark-worker.service /etc/systemd/system/   # all 3
systemctl daemon-reload
```

The live units are `disabled` (started by `bringup.sh`). Alternatively `bringup.sh`
starts Spark via `sbin/start-master.sh` + `sbin/start-workers.sh` from stackie1
using the `workers` file - either path works.

## Verify

```bash
systemctl is-active spark-master    # stackie1
systemctl is-active spark-worker    # all 3
ss -ltn | grep -E ':7077|:8090|:8091'
curl -s http://stackie1:8090 | grep -o 'Workers.*'   # master UI shows 3 workers
# functional check (needs the venv + Doris):
uv run python -c "from stackie.utils import get_spark; s=get_spark('smoke'); print(s.version)"
```

## Pitfalls

- **Worker memory branches on hostname.** If `hostnamectl` is wrong, a node grabs
  the wrong memory sizing. `provision.sh` sets the hostname; verify with `hostname`.
- **Same venv path on all nodes.** Spark sets `spark.pyspark.python = sys.executable`;
  a mismatched path breaks the H3 UDF and `stream_load` on workers.
- **spark-submit uses system python by default.** For jobs, export
  `PYSPARK_PYTHON`/`PYSPARK_DRIVER_PYTHON` to `.venv/bin/python` (see CLAUDE.md).
