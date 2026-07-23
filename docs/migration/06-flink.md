# 06 - Apache Flink 1.20.1 (JobManager + TaskManagers)

**Role:** DataStream top-K engine (the native-JVM `topkj.jar` is the one actually
used in the thesis; PyFlink couldn't sustain the fan-out). Standalone session
cluster: JobManager on stackie1, TaskManagers on all three nodes.

**Nodes:** JM + TM on **stackie1**; TM on **stackie2/3**.
**Version:** 1.20.1, Scala 2.12 build. Uses the **new** `conf/config.yaml`
(not the legacy `flink-conf.yaml`).
**Dependencies:** Java 17; connector jars + S3 plugin (via `stage_lakehouse.sh`);
RustFS for s3a checkpoints/lakehouse.

## Install

Download the Scala 2.12 tarball to `/opt/flink` on **every** node:

```bash
cd /opt
curl -fsSLO https://archive.apache.org/dist/flink/flink-1.20.1/flink-1.20.1-bin-scala_2.12.tgz
tar xzf flink-1.20.1-bin-scala_2.12.tgz
rm -rf /opt/flink && mv flink-1.20.1 /opt/flink
rm -f flink-1.20.1-bin-scala_2.12.tgz
mkdir -p /opt/flink/checkpoints
chown -R stackie:stackie /opt/flink
ls /opt/flink/lib/flink-dist-1.20.1.jar   # sanity
```

## Connector jars + S3 plugin

`cluster/stage_lakehouse.sh` stages these into `/opt/flink/lib/` (and the S3
plugin into `/opt/flink/plugins/s3-fs-hadoop/`) on all nodes:

| Jar | Version |
|-----|---------|
| `flink-sql-connector-kafka` | 3.4.0-1.20 |
| `flink-doris-connector-1.20` | 26.0.0 |
| `iceberg-flink-runtime-1.20` | 1.11.0 |
| `iceberg-aws-bundle`, `hadoop-aws` 3.3.4, `aws-java-sdk-bundle` 1.12.262, hadoop-client-api/runtime 3.3.4 | (copied from Spark jars) |
| `flink-s3-fs-hadoop` (from `/opt/flink/opt/`) -> `plugins/s3-fs-hadoop/` | 1.20.1 |

```bash
bash cluster/stage_lakehouse.sh          # from repo root
bash cluster/stage_lakehouse.sh --check  # confirm what landed
```

## Config

`provision.sh` renders from `cluster/templates/flink/`:

- `config.yaml.tmpl` -> `/opt/flink/conf/config.yaml`, filling `@@FLINK_SLOTS@@`
  (`taskmanager.numberOfTaskSlots`) and `@@STACKIE_PASS@@`. Key values:
  ```
  jobmanager.rpc.address: stackie1        jobmanager.rpc.port: 6123
  jobmanager.memory.process.size: 2048m   taskmanager.memory.process.size: 4096m
  taskmanager.numberOfTaskSlots: 4        parallelism.default: 21
  taskmanager.memory.managed.size: 1g     taskmanager.memory.jvm-metaspace.size: 512mb
  state.backend: hashmap                  state.checkpoints.dir: file:///opt/flink/checkpoints
  rest.port: 8081  rest.bind-address: 0.0.0.0   restart-strategy.type: none
  python.executable: /usr/bin/python3
  s3.endpoint: http://stackie1:9000 (path-style; keys = stackie / <SHARED_PASSWORD>)
  ```
- `masters` -> `/opt/flink/conf/masters` (`stackie1:8081`).
- `workers` -> `/opt/flink/conf/workers` (stackie1/2/3).

> **Slots = 4 per TM (12 total).** `cluster.env` `FLINK_SLOTS=4` is authoritative.
> `parallelism.default: 21` is a job-level default, not a slot count - do not
> "reconcile" it up to a 7-slots reading; the measured cluster runs 4 slots/TM.
> TM needs >=4G total (managed 1g floor); do not shrink `process.size` below 4096m.

## Start method

The live cluster starts Flink with the **bundled script**, not a systemd unit -
`bringup.sh` runs `/opt/flink/bin/start-cluster.sh` from stackie1 (it reads
`masters`/`workers` and SSHes to each TM). This is the primary method:

```bash
/opt/flink/bin/start-cluster.sh   # from stackie1
/opt/flink/bin/stop-cluster.sh
```

**Optional** boot-persistent unit: copy `systemd/flink.service` to
`/etc/systemd/system/` on stackie1 (it wraps `start-cluster.sh`/`stop-cluster.sh`,
`Type=forking`, User=stackie). Use one or the other, not both.

## Verify

```bash
curl -s http://stackie1:8081/overview    # slots-total = 12 (3 TMs x 4)
ss -ltn | grep -E ':6123|:8081'
jps -l | grep -E 'StandaloneSessionClusterEntrypoint|TaskManagerRunner'
```

`bringup.sh`/`flink_up` in the bench harness polls `localhost:8081/overview` for
>=12 slots before proceeding.

## Pitfalls

- **Uses `conf/config.yaml`, not `flink-conf.yaml`.** The legacy file is empty;
  editing it does nothing on 1.20.
- **`restart-strategy.type: none`** - a failed job does not auto-restart (deliberate
  for clean benchmark runs). Resubmit manually.
- **S3 plugin must be in `plugins/s3-fs-hadoop/`**, not just `lib/`, for
  `s3a://` checkpoints - `stage_lakehouse.sh` copies it there.
