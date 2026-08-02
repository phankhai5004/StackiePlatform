# Infrastructure migration guide — install from bare metal

> **The live cluster is now the 6-node bd deployment — see `docs/BD_CLUSTER.md`**
> for what actually runs there. These files describe installing the stackie
> 3-node layout; bd differs (no Flink, no Grafana, platform-provided RustFS,
> `stackie-`-prefixed units under `/home/hpcc/stackie`, and a noavx2 Doris build).

This directory tells a (human or Claude) agent how to reinstall the 3-node
`stackie1/2/3` streaming/lakehouse cluster on **fresh Ubuntu machines**, from
bare OS to healthy services.

It is the **install prequel** to `docs/CLUSTER.md`. `CLUSTER.md` *wires* an
already-installed cluster (renders configs, does the one-time bootstrap, starts
services); it explicitly does not install the packages. These docs fill that
gap: OS prep, download + unpack binaries into `/opt`, and the systemd units
(which are **not otherwise checked into the repo**). After Phase A here, you hand
off to the existing `cluster/` tooling.

## Read order

| File | Covers |
|------|--------|
| `00-prerequisites.md` | OS baseline: user, SSH trust, Java 17, Python/uv, swap-off, sysctl/ulimits, firewall, `/etc/hosts` |
| `01-chrony.md` | Time sync (stackie1 = server, 2/3 = clients) |
| `02-kafka.md` | Kafka 4.1.2 KRaft, 3-broker combined |
| `03-doris.md` | Doris 4.0.5 FE (stackie1) + BE (stackie2/3) |
| `04-rustfs.md` | RustFS 1.0.0-beta.1 S3 (distributed erasure, all 3 nodes) |
| `05-spark.md` | Spark 3.5.8 master + workers + jars |
| `06-flink.md` | Flink 1.20.1 JM + TMs |
| `07-grafana.md` | Grafana 13.0.1 + Doris datasource + dashboards |
| `08-gravitino.md` | Gravitino 1.2.1 Iceberg REST catalog + lakehouse jars |
| `99-verify.md` | End-to-end health checks + smoke test |
| `systemd/` | Reference copies of every `.service` unit (place in `/etc/systemd/system/`) |

## The two-layer model

**Layer 1 (these docs) — install, per node.** Get binaries into `/opt` and the
systemd units into place. This is the part with no prior automation.

**Layer 2 (existing `cluster/` tooling) — wire + bootstrap + start.** Do NOT
re-specify config values by hand; `cluster/provision.sh` renders every config
from `cluster/templates/*` using the single source of truth `cluster/cluster.env`
and pushes it over SSH. Then `cluster/bringup.sh` starts everything in order.

## End-to-end phase flow

```
Phase A  (per node, these docs)     bare OS -> binaries in /opt -> systemd units
   |
Phase B  (control host, cluster/)   edit cluster/cluster.env  ->  bash cluster/provision.sh
   |                                 (renders + pushes kafka/doris/spark/flink/chrony configs + /etc/hosts)
   |
Phase C  (one-time bootstrap)       KRaft format + topics, Doris ADD BACKEND + DDL,
   |                                 RustFS bucket, Grafana datasource/dashboards, Gravitino MariaDB
   |                                 (steps in docs/CLUSTER.md §3 + each service file's "Bootstrap")
   |
Phase D  (start + verify)           bash cluster/bringup.sh start   ->   99-verify.md
```

Phases B, C, D are already documented in `docs/CLUSTER.md`. These files add the
per-service install detail (Phase A) and the bootstrap specifics each service
needs, then point back at `CLUSTER.md`.

## Version + source matrix

| Service | Version | Install method | Path | systemd unit |
|---------|---------|----------------|------|--------------|
| chrony | distro | `apt` | `/etc/chrony/` | `chrony.service` (distro) |
| Kafka | 4.1.2 (Scala 2.13, KRaft) | tarball | `/opt/kafka` | `kafka.service` |
| Doris | 4.0.5-rc01 | tarball | `/opt/doris` (`fe/ be/ ms/`) | `doris-fe.service`, `doris-be.service` (new) |
| RustFS | 1.0.0-beta.1 | binary | `/usr/local/bin/rustfs` | `rustfs.service` |
| Spark | 3.5.8 (hadoop3, scala 2.12) | tarball | `/opt/spark` | `spark-master.service`, `spark-worker.service` |
| Flink | 1.20.1 (scala 2.12) | tarball | `/opt/flink` | script (`start-cluster.sh`) or optional `flink.service` |
| Grafana | 13.0.1 | deb / apt | `/usr/share/grafana` | `grafana-server.service` |
| Gravitino | 1.2.1 | `cluster/install_gravitino.sh` | `/opt/gravitino` | script-managed |
| Java | OpenJDK 17.0.18 | `apt` | `/usr/lib/jvm/java-17-openjdk-amd64` | — |
| Python + uv | 3.12.3 + uv 0.11.9 | `apt` + installer | project `.venv` | — |

Versions confirmed on the live cluster (Ubuntu 24.04.4 LTS, kernel 6.8, x86_64;
each node 8 vCPU / 15 GiB RAM / 500 GB SSD). The Spark/Flink/Iceberg pins also
appear in `cluster/stage_lakehouse.sh`.

## Node role matrix

| Service | stackie1 | stackie2 | stackie3 |
|---------|:--------:|:--------:|:--------:|
| chrony | server | client | client |
| Kafka broker | 1 | 2 | 3 |
| Doris FE | yes | - | - |
| Doris BE | - | yes | yes |
| RustFS | yes (4 disks) | yes (4 disks) | yes (4 disks) |
| Spark | master + worker | worker | worker |
| Flink | JobManager + TM | TM | TM |
| Grafana | yes | - | - |
| Gravitino | yes | - | - |

Per-node values (node.id, `advertised.listeners`, `priority_networks`, Spark
worker memory 11g on stackie1 vs 10g on 2/3) are filled automatically by
`provision.sh` from `cluster.env` — you do not edit them by hand.

## Dependency / start order

```
chrony  ─┐
          ├─►  Kafka (all 3)  ─┐
RustFS ──┘   (needs all 3 to    ├─►  Spark master+workers ─┐
             form S3 quorum)     │                          ├─► Grafana
                     Doris FE ───┤                          │
                        └► Doris BE (x2)                     │
                                 └─►  Flink JM+TMs ──────────┘
                                      Gravitino (lakehouse profile)
```

`cluster/bringup.sh` encodes this order and supports profiles: `lambda`
(chrony/kafka/doris/rustfs/spark/flink), `lakehouse`
(chrony/kafka/rustfs/gravitino/spark/flink), `all` (+grafana).

## Secrets

The cluster reuses one shared password across Doris, RustFS, Grafana, and
Gravitino. In these docs it appears as `<SHARED_PASSWORD>`. **Set a fresh value
per cluster** — migration is the natural rotation point (rotating it is a
standing hardening item). The one place to set it is `STACKIE_PASS` in
`cluster/cluster.env`; `provision.sh`/`stage_lakehouse.sh` propagate it into the
rendered Spark/Flink/Gravitino configs. Note: the Python package
(`src/stackie/common.py`, `utils.py`) still hardcodes the literal, so either keep
`STACKIE_PASS` matching the code or do the env refactor (see `CLUSTER.md` notes).
