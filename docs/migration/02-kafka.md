# 02 - Kafka 4.1.2 (KRaft, 3-broker combined)

**Role:** telemetry transport. 3 brokers in **KRaft** mode, each node is a
**combined broker + controller**. Topic `ufms.telemetry` (12 partitions,
replication 3, zstd) is the main stream; `ufms.telemetry.acc` (1 partition) is
the deterministic accuracy topic.

**Nodes:** all three (node.id 1/2/3).
**Version:** 4.1.2, Scala 2.13 build.
**Dependencies:** Java 17. Format step must run before first start.

## Install

Download the Scala 2.13 tarball and unpack to `/opt/kafka` on **every** node:

```bash
cd /opt
curl -fsSLO https://archive.apache.org/dist/kafka/4.1.2/kafka_2.13-4.1.2.tgz
tar xzf kafka_2.13-4.1.2.tgz
rm -rf /opt/kafka && mv kafka_2.13-4.1.2 /opt/kafka
rm -f kafka_2.13-4.1.2.tgz
mkdir -p /opt/kafka/data
chown -R stackie:stackie /opt/kafka
/opt/kafka/bin/kafka-topics.sh --version   # 4.1.2
```

## Config

**Only `config/server_combined.properties` is used** (the running unit points at
it). Ignore the stock `server.properties` / `controller.properties` - on the old
cluster those diverged and a leftover dedicated-controller unit failed; do not
reintroduce them.

`provision.sh` renders it from
`cluster/templates/kafka/server_combined.properties.tmpl`, filling `@@NODE_ID@@`
(1/2/3) and `@@ADVERTISED_IP@@` (that node's IP). Key values:

```
process.roles=broker,controller
node.id=<1|2|3>
controller.quorum.voters=1@stackie1:9093,2@stackie2:9093,3@stackie3:9093
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093
advertised.listeners=PLAINTEXT://<this-node-IP>:9092
controller.listener.names=CONTROLLER
log.dirs=/opt/kafka/data
offsets.topic.replication.factor=3
transaction.state.log.replication.factor=3
transaction.state.log.min.isr=2
log.retention.hours=168
log.segment.bytes=1073741824
```

`num.partitions=1` is the broker default; the real topic partition counts are set
at topic-create time (below), not here.

## systemd unit

Copy `systemd/kafka.service` (in this directory) to `/etc/systemd/system/` on
every node. It runs as `stackie`, sets `JAVA_HOME` + `KAFKA_HEAP_OPTS=-Xmx1g
-Xms1g`, `LimitNOFILE=100000`, and starts `server_combined.properties`:

```bash
cp docs/migration/systemd/kafka.service /etc/systemd/system/
systemctl daemon-reload
# do NOT start yet - format storage first (bootstrap below)
```

The live unit is left `disabled` (started by `bringup.sh`, not on boot). Run
`systemctl enable kafka` if you want boot-start.

## Bootstrap (one-time, fresh cluster)

1. **Generate a fresh cluster id** (do not reuse an old cluster's UUID) and put
   it in `cluster/cluster.env` as `KAFKA_CLUSTER_ID`:
   ```bash
   /opt/kafka/bin/kafka-storage.sh random-uuid
   ```
2. **Format KRaft storage on every node** with that id:
   ```bash
   source cluster/cluster.env
   for h in $NODES; do
     ssh $h "$KAFKA_HOME/bin/kafka-storage.sh format -t $KAFKA_CLUSTER_ID \
             -c $KAFKA_HOME/config/$KAFKA_CONFIG --ignore-formatted"
   done
   ```
3. **Start brokers** (`systemctl start kafka` on each, or `bringup.sh start`).
4. **Create topics:**
   ```bash
   K=/opt/kafka/bin/kafka-topics.sh
   $K --bootstrap-server stackie1:9092 --create --topic ufms.telemetry \
      --partitions 12 --replication-factor 3 --config compression.type=zstd
   $K --bootstrap-server stackie1:9092 --create --topic ufms.telemetry.acc \
      --partitions 1 --replication-factor 3 --config compression.type=zstd
   ```

## Verify

```bash
systemctl is-active kafka                                   # active on all 3
ss -ltn | grep -E ':9092|:9093'                             # both listening
/opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 --list
/opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 \
   --describe --topic ufms.telemetry                        # 12 partitions, ISR=3
```

## Pitfalls

- **Three config files exist in the tarball.** Use only
  `server_combined.properties`. Do not enable a separate `kafka-controller.service`
  alongside the combined broker - node.id collides.
- **cluster.id must match across nodes and match `meta.properties`.** Format all
  nodes with the same freshly generated id. Reformatting an existing data dir
  needs `--ignore-formatted` (or wipe `/opt/kafka/data`).
- **All 3 controllers must be reachable** for the KRaft quorum to elect a leader;
  bring the brokers up together.
