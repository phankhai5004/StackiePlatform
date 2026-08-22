# bd cluster — as-built service infrastructure

What actually runs on the 6-node **bd** cluster, where, on which ports, and how to
operate it. This is the live thesis cluster; the stackie machines are retired
except as a rollback path.

Read this alongside, not instead of, the other two cluster docs:

| Doc | Cluster | Purpose |
|-----|---------|---------|
| **this file** | bd-1…bd-6 | as-built inventory of the live deployment |
| `docs/CLUSTER.md` | stackie1/2/3 | wiring runbook for the old 3-node cluster |
| `docs/migration/` | stackie1/2/3 | bare-metal install prequel for the old cluster |

The stackie docs still describe a 3-node layout with Flink, Grafana and our own
RustFS. None of that is true on bd. Their procedures (`cluster/provision.sh`,
`cluster/bringup.sh`) do carry over, because the tooling is driven entirely by
`cluster/cluster.env`, which now holds the bd IPs and roles.

Values below were verified against the live cluster on 2026-08-02.

## Topology

All six nodes: 8 vCPU, 15 GiB RAM, 49 GB root disk, Ubuntu 22.04, LAN `10.1.11.x`.
Reachable only over the OpenVPN tunnel.

| Node | IP | Our roles | Free disk |
|------|----|-----------|-----------|
| bd-1 | 10.1.11.5 | **none** (platform k8s control plane) | 18 G |
| bd-2 | 10.1.11.6 | coordinator: Doris FE, Kafka b1, Spark master, Gravitino, MariaDB | 12 G |
| bd-3 | 10.1.11.7 | Doris BE, Kafka b2, Spark worker | 17 G |
| bd-4 | 10.1.11.8 | Doris BE, Kafka b3, Spark worker | 18 G |
| bd-5 | 10.1.11.9 | Doris BE, Spark worker | 23 G |
| bd-6 | 10.1.11.10 | Doris BE, Spark worker, PostgreSQL, **Metabase** | 24 G |

bd-2 is the tightest on disk and the busiest; bd-5 and bd-6 have the most room.

### The stackie1/2/3 aliases

`/etc/hosts` on every node maps the old names onto bd:

```
10.1.11.6  bd-2  stackie1
10.1.11.7  bd-3  stackie2
10.1.11.8  bd-4  stackie3
```

This exists so ~130 files that hardcode `stackie1` (the Python package, the bench
harness, Spark/Kafka configs) keep resolving with zero edits. Spark's master URL
is literally `spark://stackie1:7077`.

**A reboot wipes `/etc/hosts`** — the platform regenerates it. Each node therefore
has `add-host.service` (enabled), a saved block at `/etc/stackie-hosts.block`, and
an `@reboot` cron entry that re-appends it. Services addressed by IP survive a
reboot regardless; services addressed by alias do not until that fires. New code
should prefer IPs.

## Service matrix

| Service | Node(s) | systemd unit | Ports | Version / path |
|---------|---------|--------------|-------|----------------|
| Doris FE | bd-2 | `doris-fe` | 9030 mysql, 8030 http, 9010, 9020 | 4.0.5, `/home/hpcc/stackie/doris/fe` |
| Doris BE | bd-3,4,5,6 | `doris-be` | 9050, 9060, 8040, 8050, 8060 | 4.0.5 **noavx2**, `mem_limit 7G` |
| Kafka | bd-2,3,4 | `kafka` | 9092, 9093 | 4.1.2 KRaft combined, `/home/hpcc/stackie/kafka` |
| Spark master | bd-2 | `stackie-spark-master` | 7077, UI 8090 | 3.5.8, `/home/hpcc/stackie/spark` |
| Spark worker | bd-3,4,5,6 | `stackie-spark-worker` | UI 8091 | 6 cores / 9 GiB each |
| Gravitino Iceberg REST | bd-2 | `stackie-gravitino` | 9181 | 1.2.1, `/home/hpcc/stackie/gravitino` |
| MariaDB | bd-2 | `mariadb` | 3306 | 10.6.23, db `gravitino_iceberg` |
| PostgreSQL | bd-6 | `postgresql@16-main` | 5432 | 16.14 (PGDG), db `metabaseappdb` |
| Metabase | bd-6 | `stackie-metabase` | 4000 | v0.62.1 on Java 21, `/home/hpcc/stackie/metabase` |
| Live-demo dashboard | bd-6 | none (script) | 8501 | Streamlit + pydeck, `cluster/live_demo.sh streamlit` |

Everything ours lives under **`/home/hpcc/stackie/`**, never `/opt`, and runs as
`hpcc`. Unit names are **`stackie-`-prefixed** wherever the platform has a unit of
the same name — `spark-master.service` and `spark-worker.service` already belong to
the platform, and installing over them would clobber a live tenant's config.

Java 17 (`/usr/lib/jvm/java-17-openjdk-amd64`) is the default and runs Doris FE,
Kafka, Spark and Gravitino. bd-6 additionally has Java 21 for Metabase, which is
built for it; the Metabase unit pins the absolute path rather than changing the
system default.

### Per-node grid

| Service | bd-1 | bd-2 | bd-3 | bd-4 | bd-5 | bd-6 |
|---------|:----:|:----:|:----:|:----:|:----:|:----:|
| Doris FE | - | yes | - | - | - | - |
| Doris BE | - | - | yes | yes | yes | yes |
| Kafka broker | - | 1 | 2 | 3 | - | - |
| Spark | - | master | worker | worker | worker | worker |
| Gravitino | - | yes | - | - | - | - |
| MariaDB | - | yes | - | - | - | - |
| PostgreSQL | - | - | - | - | - | yes |
| Metabase | - | - | - | - | - | yes |
| Live demo | - | pipeline | - | - | - | dashboard |

### Live state at survey time

- Doris FE `10.1.11.6` FOLLOWER, alive. Four BEs alive, 104 / 119 / 124 / 146 tablets.
- Spark master `spark://stackie1:7077` ALIVE, four workers, **24 cores / 36 GiB**, none in use.
- Kafka topics: `ufms.telemetry` (12 partitions, RF 3) and `ufms.telemetry.acc`.
- Metabase `http://10.1.11.10:4000` healthy.

## Not deployed on bd, on purpose

- **Flink** — excluded from the thesis; the study is Spark-only. Removed from
  `provision.sh`/`bringup.sh`.
- **Grafana** — never installed here. Metabase is the BI layer. `bringup.sh` still
  has a `grafana-server` branch in the `all` profile; it is a no-op.
- **Our own RustFS** — the platform already runs RustFS on 9000/9001 on every node,
  so we reuse it rather than fight for the ports. Endpoint `10.1.11.6:9000`
  (path-style), our bucket `stackie-thesis`.
- **chrony** — `USE_CHRONY=0` in `cluster.env`; the platform runs systemd-timesyncd
  and every node is NTP-synced. bd-1 is left untouched.

## Shared-platform tenancy

bd is a live HPCC "data-platform" (`dsp.hpcc`) that has been up for months and is
shared with other tenants. We are guests. Coexist, do not bulldoze.

- **bd-1 is the k8s control plane** — etcd (2379/2380), kube-apiserver (6443),
  kubelet, kube-proxy, NFS exports, MinIO. It carries **none** of our services.
- **RustFS** listens on 9000/9001 on all six nodes. Not ours; do not restart it.
- **The platform runs its own Spark**: `spark-worker.service` is active on bd-2
  through bd-6, pointed at `spark://spark-master:7077` (bd-1). It coexists with our
  `stackie-spark-worker`, which means the CPUs are oversubscribed — the platform
  worker claims 8 cores and ours claims 6. Run benchmarks only when the platform's
  Spark is idle, and expect CPU steal from other VMs regardless (13–17% was measured
  during a contention episode that invalidated a benchmark run).
- nginx on bd-6:80 is the platform's.

**Before installing any unit or claiming any port**, check both:

```bash
ls /etc/systemd/system/*.service
ss -tlnp
```

## Operating it

```bash
bash cluster/bringup.sh start [lambda|lakehouse|all]   # default: all
bash cluster/bringup.sh status
bash cluster/bringup.sh stop
```

Run from a host with root SSH to every bd node. Profiles (`cluster/bringup.sh`,
`want()`):

| Profile | Kafka | Doris | Gravitino | Spark | Grafana |
|---------|:-----:|:-----:|:---------:|:-----:|:-------:|
| `lambda` | yes | yes | - | yes | - |
| `lakehouse` | yes | - | yes | yes | - |
| `all` | yes | yes | yes | yes | (no-op) |

Start order is kafka → doris FE → doris BE → gravitino → spark master → spark
workers → grafana; stop is the reverse. The two profiles exist so the idle engine's
JVMs are not holding RAM during a benchmark of the other.

**Metabase and PostgreSQL are not in `bringup.sh`.** They are `systemctl enable`d on
bd-6 and run continuously, independent of the profiles. Manage them directly, or via
`cluster/install_metabase.sh {start|stop|status}`.

### Tooling

| Script | Does |
|--------|------|
| `cluster/cluster.env` | single source of truth: IPs, role lists, ports, paths, secret |
| `cluster/provision.sh` | render `cluster/templates/*` and push configs + `/etc/hosts` over SSH |
| `cluster/bringup.sh` | start/stop/status in dependency order, per profile |
| `cluster/install_gravitino.sh` | install/configure the Iceberg REST catalog |
| `cluster/install_metabase.sh` | install Metabase + PostgreSQL 16, restore an app DB, repoint sources |
| `cluster/migrate_doris_db.py` | copy a whole Doris database between clusters |
| `cluster/check_infection.sh` | IoC scan (the 2026-06-09 cryptominer incident) |

## Data inventory

| Database | Contents |
|----------|----------|
| `stackie` | `gps_raw` — 1,002,322,490 rows, 11.46 GB, Jan–Jun 2025 UFMS telemetry |
| `ufms` | thesis result tables; `platform_results` holds 164 benchmark rows, `live_cells`/`live_metrics` are the live demo's sinks (added 2026-08-04, 3-day dynamic partitions) |
| `bus_ops` | 27 tables + 7 views, 0.03 GB — backs every saved Metabase question |

Object store: platform RustFS at `10.1.11.6:9000`, bucket **`stackie-thesis`**,
prefixes `lakehouse/` (Iceberg warehouse) and `shared/` (the benchmark grid
datasets). Other buckets on that endpoint (`team1`, `team2`, `test`, `stackie`)
belong to other tenants.

There is **no route from bd back to stackie**, even by public IP. Cross-cluster
transfers relay through the workstation, which reaches both;
`cluster/migrate_doris_db.py` is that path for a Doris database.

## Live top-K demo

The real-time busiest-H3-cell demo (Kafka → Spark → Doris → Streamlit) is split
across two nodes and is **not** managed by `bringup.sh`:

```bash
# pipeline, on bd-2 (it holds the data/ symlink to /home/hpcc/stackie/data)
su hpcc -c 'cd /home/hpcc/stackie/DATN && RATE=3000 TRIGGER=5 bash cluster/live_demo.sh start'
su hpcc -c 'cd /home/hpcc/stackie/DATN && bash cluster/live_demo.sh status'

# dashboard, on bd-6
su hpcc -c 'cd /home/hpcc/stackie/DATN && bash cluster/live_demo.sh streamlit'   # :8501
```

Run both as `hpcc`, not root — root-owned files under `/home/hpcc/stackie/DATN`
are how the checkpoint-permission failure starts. The Spark job is capped at 8
executor cores because the platform's own Spark workers share these nodes.
`CLAUDE.md` carries the tuning knobs and the failure modes.

## Credentials

One shared password across Doris, RustFS-adjacent config, Gravitino and Metabase's
app DB: `STACKIE_PASS` in `cluster/cluster.env`. Platform RustFS uses its own
account, `rustfsadmin`. Metabase's admin login is `stackie@email.com`.

Rotating the shared password means editing code, not just config: the literal is
duplicated in `src/stackie/common.py`, `src/stackie/utils.py` and roughly forty
scripts. This remains a standing hardening item.

## Health checks

```bash
# Doris: FE follower alive, 4 BEs alive
mysql -h 10.1.11.6 -P 9030 -u root -p"$STACKIE_PASS" -e "SHOW FRONTENDS\G SHOW BACKENDS\G"

# Spark: 4 workers, 24 cores
curl -s http://10.1.11.6:8090/json/ | python3 -m json.tool | head -20

# Kafka topics
/home/hpcc/stackie/kafka/bin/kafka-topics.sh --bootstrap-server bd-2:9092 --list

# Gravitino (only when the lakehouse profile is up)
curl -s -o /dev/null -w '%{http_code}\n' http://10.1.11.6:9181/iceberg/v1/config

# Metabase
curl -s http://10.1.11.10:4000/api/health          # {"status":"ok"}

# S3 bucket
python3 -c "import boto3,botocore; s=boto3.client('s3',endpoint_url='http://10.1.11.6:9000',
  aws_access_key_id='rustfsadmin', aws_secret_access_key='<secret>',
  config=botocore.config.Config(s3={'addressing_style':'path'}));
  print([b['Name'] for b in s.list_buckets()['Buckets']])"
```

`bash cluster/bringup.sh status` wraps most of these and prints the endpoint list.

## States that look like faults but are not

- **`stackie-gravitino` shows `failed`.** Its stop script exits 143 on SIGTERM, which
  systemd records as a failure. It is profile-toggled, so a `failed` state after a
  `stop` is expected, not a crash.
- **Metabase takes ~90 s to restart.** Its notification worker throws on shutdown and
  the JVM lingers until systemd's SIGKILL at `TimeoutStopSec`. The unit is fine.
- **`postgresql.service` shows `active (exited)`** on bd-6. That is the distro wrapper;
  the real service is `postgresql@16-main`.

## Gotchas

- **Doris BE needs the noavx2 build.** bd CPUs report as "Common KVM processor" and
  expose no AVX2. The stock `apache-doris-4.0.5-bin-x64` BE dies instantly with
  `traps: doris_be trap invalid opcode` (SIGILL) and writes no application log. Use
  `apache-doris-4.0.5-bin-x64-noavx2.tar.gz`. The FE is pure Java and runs on either.
- **Python needs `numpy<2` and `pandas<2.2`.** numpy 2.x wheels assume x86-64-v2 and
  crash on this CPU with `NumPy was built with baseline optimizations (X86_V2) but your
  machine doesn't support` it.
- **`uv sync` hangs** on bd (network stall on the ~300 MB pyspark wheel). Build a
  minimal venv instead; pyspark comes from `SPARK_HOME`, not the venv.
- **Inter-node SSH**: root SSH bd-2 → bd-3..6 was added for the benchmark control host.
  `hpcc` cannot SSH between nodes.
- Doris sysctl on the BE nodes: `vm.max_map_count` ≥ 2000000, `overcommit_memory=1`,
  swap off.

### Disk exhaustion is the recurring failure mode

It has already taken down two databases, both times through an unrotated log:

- **stackie3**: Metabase logged with `StandardOutput=append:` and no rotation.
  `metabase.log` reached 1.2 GB, filled the disk, and its PostgreSQL app DB
  crash-stopped with `PANIC: could not write ... No space left on device`. Automatic
  recovery then failed on the same error, and Metabase served a dead app DB for five
  days before anyone noticed — it answers `/api/health` either way.
- **stackie1**: the disk hit 100%, and Doris FE hung **indefinitely** in
  `waitForReady`. BDB JE refuses to open with under 1 GB free, and the FE logs that
  refusal every 10 seconds, consuming what little is left. It sat there 16 hours.

With 12–24 GB free per bd node this is a live risk. Mitigations in place: the Metabase
unit logs to journald with `JAVA_OPTS=-Xmx2g`; the Doris FE log directory should be
watched. Recovery pattern when it happens — free rotated logs only, never data:

```bash
rm -f /var/log/syslog.1
journalctl --vacuum-size=200M
truncate -s 0 <live-but-huge-log>            # safe against an open append FD
find <logdir> -name '*.log.2026*' -mtime +3 -delete
```

Then restart the wedged service. Doris FE needs ≥ 1 GB free before it will start.
