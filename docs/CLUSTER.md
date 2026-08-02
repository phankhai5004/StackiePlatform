# Cluster runbook: replicate the Stackie cluster

> **The live cluster is now the 6-node bd deployment — see `docs/BD_CLUSTER.md`.**
> This file remains the record of the stackie1/2/3 cluster the thesis benchmark
> figures were measured on. Its tooling (`cluster/provision.sh`, `bringup.sh`)
> still applies, since `cluster/cluster.env` now holds the bd IPs and roles, but
> the topology below (3 nodes, Flink, Grafana, own RustFS) does not describe bd.

This describes how to stand up the 3-node `stackie1/2/3` cluster (Kafka, Doris,
Spark, Flink, RustFS, Grafana, chrony) on a new set of machines, from a single
config file.

## The idea: hostnames are the abstraction

Every script and the Python package address nodes by the names `stackie1`,
`stackie2`, `stackie3`, never by IP. So moving to new hardware means pointing
those three names at the new IPs (via `/etc/hosts` and each node's own hostname).
No application code changes. The only env-specific value that is not a hostname
is the shared password, which the code still hardcodes, so reuse it (or do the
optional env refactor noted at the bottom).

Single source of truth: `cluster/cluster.env`. Edit the three IPs, run
`provision.sh`, do the one-time bootstrap, then `bringup.sh start`.

## Topology

| Node | IP (set in cluster.env) | Roles | Key ports |
|------|------|-------|-----------|
| stackie1 | `STACKIE1_IP` | Kafka broker 1, Doris FE, Spark master+worker, Flink JM+TM, RustFS, Grafana, chrony server | kafka 9092/9093, FE 9030 (mysql) / 8030 (http), spark 7077 (UI 8090/8091), flink 8081, rustfs 9000, grafana 3000 |
| stackie2 | `STACKIE2_IP` | Kafka broker 2, Doris BE, Spark worker, Flink TM, chrony client | kafka 9092/9093, BE 9060/9050/8040, spark UI 8091 |
| stackie3 | `STACKIE3_IP` | Kafka broker 3, Doris BE, Spark worker, Flink TM, chrony client | same as stackie2 |

Measured hardware (per node): 8 vCPU (Intel Xeon Gold 6148 @ 2.40 GHz), 15 GiB RAM,
500 GB SSD. Kafka topic
`ufms.telemetry` is 12 partitions / replication 3; `ufms.telemetry.acc` is 1
partition (deterministic accuracy runs). Flink TM = 4 slots (12 total).

## Prerequisites on the 3 new machines

- Ubuntu-like Linux, root SSH from the control host to all three nodes.
- Java 17 at `/usr/lib/jvm/java-17-openjdk-amd64`.
- Software unpacked under the paths in `cluster.env`: Kafka 4.1.x `/opt/kafka`,
  Doris 4.0.x `/opt/doris` (fe + be), Spark `/opt/spark`, Flink 1.20.x
  `/opt/flink`, RustFS binary `/usr/local/bin/rustfs` with its volume dirs, the
  shared venv at the same path on every node (`uv sync` once).
- `chrony` installed; `grafana-server` and `rustfs` systemd units present.
- Doris requirement: **swap OFF** on the BE nodes (stackie2/3).

This runbook configures and wires the cluster; it does not install the packages.

## Files

```
cluster/cluster.env              # single source of truth (edit IPs here)
cluster/provision.sh             # render templates + push configs over SSH
cluster/bringup.sh               # start/stop/status in dependency order
cluster/templates/               # per-service config templates (@@PLACEHOLDERS@@)
  hosts.tmpl  kafka/  doris/  spark/  flink/  chrony/
cluster/grafana_*.json           # Grafana dashboards (import after bring-up)
```

Per-node fields the templates carry: Kafka `node.id` + `advertised.listeners`,
Doris `priority_networks` (per-node `/32`) and BE `mem_limit`, chrony `allow`
lines, Spark S3 secret, Flink slots. Everything else uses the hostnames and is
identical across nodes.

## Step 1 — edit cluster.env

Set `STACKIE1_IP/2/3` to the new machines. Keep `STACKIE_PASS` equal to the value
hardcoded in `src/stackie/common.py` and `src/stackie/utils.py` (currently
`Stackie@DATN253`). Adjust `DORIS_BE_MEM_LIMIT`, `FLINK_SLOTS`, etc. only if the
new hardware differs.

## Step 2 — provision

```bash
bash cluster/provision.sh --dry-run     # renders to cluster/rendered/<host>/, pushes nothing
bash cluster/provision.sh               # sets /etc/hosts + hostname and pushes all configs
```

`--dry-run` is safe to inspect first. The real run, per node, replaces the managed
`/etc/hosts` block, runs `hostnamectl set-hostname`, and writes the Kafka / Doris /
Spark / Flink / chrony configs.

## Step 3 — one-time bootstrap (fresh cluster only)

These initialize state and are not repeated on later provisions.

1. Format Kafka KRaft storage on every node (same cluster id from cluster.env):
   ```bash
   source cluster/cluster.env
   for h in $NODES; do
     ssh $h "$KAFKA_HOME/bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID \
             -c $KAFKA_HOME/config/$KAFKA_CONFIG --ignore-formatted"
   done
   ```
2. Start Kafka (Step 4), then create topics:
   ```bash
   kafka-topics.sh --bootstrap-server stackie1:9092 --create --topic $KAFKA_TOPIC \
     --partitions $KAFKA_TOPIC_PARTITIONS --replication-factor $KAFKA_TOPIC_REPLICATION --config compression.type=zstd
   kafka-topics.sh --bootstrap-server stackie1:9092 --create --topic $KAFKA_ACC_TOPIC \
     --partitions 1 --replication-factor 3 --config compression.type=zstd
   ```
3. Start Doris FE, then register the BEs (run on stackie1 against the FE):
   ```sql
   ALTER SYSTEM ADD BACKEND "stackie2:9050";
   ALTER SYSTEM ADD BACKEND "stackie3:9050";
   ```
   Set the root password to `STACKIE_PASS`, then create the databases and sink
   tables: `stackie` (source `gps_raw`) and `ufms` (`topk_oracle`, `topk_cells`,
   `bench_results`, `cost_results`, the domain + live tables). Schemas are
   documented in `CLAUDE.md` ("Doris schemas").
4. RustFS: ensure the bucket `S3_BUCKET` exists (creds `S3_ACCESS_KEY` /
   `STACKIE_PASS`).
5. Grafana: log in as `GRAFANA_ADMIN_USER`, add Doris as a MySQL datasource
   (`stackie1:9030`, db `ufms`, user `root`), import `cluster/grafana_*.json`.

## Step 4 — bring up

```bash
bash cluster/bringup.sh start     # chrony -> kafka -> doris FE/BE -> spark -> flink -> rustfs -> grafana
bash cluster/bringup.sh status
bash cluster/bringup.sh stop      # reverse order
```

## Step 5 — verify

```bash
getent hosts stackie1 stackie2 stackie3                 # names resolve to new IPs
kafka-topics.sh --bootstrap-server stackie1:9092 --list # ufms.telemetry[.acc]
mysql -h stackie1 -P 9030 -u root -p"$STACKIE_PASS" -e "SHOW BACKENDS\G"   # 2 BEs alive
curl -s localhost:8081/overview                         # Flink slots total
# Spark master UI: stackie1:8090   RustFS: stackie1:9000   Grafana: stackie1:3000
uv run python -c "from stackie.common import stream_load; print(stream_load('bench_results', []))"
```

End-to-end smoke (the deterministic accuracy path):
```bash
uv run python bench/extract_medium_sorted.py    # if data/medium_sorted absent
uv run python bench/oracle_build.py --slice medium
ACCURACY=1 WARM_UP_S=20 STEADY_STATE_S=150 SMOKE_ALGOS="exact ss" \
  SMOKE_ENGINES="python spark flink" bash bench/run.sh --sweep smoke --accuracy
```
Expect P@K = 1.0 / ARE = 0.0, identical across engines.

Security baseline: run `bash cluster/check_infection.sh` on each node.

## Notes and caveats

- **Password is still hardcoded in code.** `STACKIE_PASS` in cluster.env documents
  it and feeds the Spark S3 secret, but `common.py`/`utils.py` and ~40 scripts
  embed the literal. To rotate it you must change the code too (grep
  `Stackie@DATN253`). Left as an optional refactor (read creds from cluster.env /
  env vars), consistent with the hardening note in `CLAUDE.md`.
- **Run provision/bringup from a host with root SSH to all three nodes** (stackie1
  works; it already has keys to stackie2/3, as `bench/run.sh` relies on).
- `cluster/rendered/` (dry-run output) is git-ignored.
- chrony provides LAN time coherence only, not absolute UTC (no upstream NTP
  reachable); fine for hop-delta latency, declared in the thesis Threats to
  Validity.
- Values captured from the live cluster on 2026-06-15 (Flink 4 slots/TM, BE
  mem_limit 7G). Update cluster.env if the new hardware differs.
