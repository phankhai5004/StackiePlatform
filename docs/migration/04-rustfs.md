# 04 - RustFS 1.0.0-beta.1 (S3-compatible object store)

**Role:** S3-compatible object storage (bucket `stackie`). Feeds Spark via S3A
(parquet), holds the Iceberg lakehouse warehouse (`s3://stackie/lakehouse/iceberg`),
and the Lambda raw landing.

**Nodes:** all three - a **single distributed erasure set** spanning
3 nodes x 4 disks = 12 volumes. The cluster only comes up when **all 3 nodes**
are running (the unit waits for peers).
**Version:** 1.0.0-beta.1.
**Dependencies:** `netcat-openbsd` (`nc`, used by the peer-wait); network between
nodes on 9000.

## Install

RustFS is a single static binary. Download the 1.0.0-beta.1 release from the
project's GitHub releases (<https://github.com/rustfs/rustfs/releases>) and place
it at `/usr/local/bin/rustfs` on **every** node:

```bash
# fetch the 1.0.0-beta.1 linux x86_64 binary, then:
install -m 0755 rustfs /usr/local/bin/rustfs
/usr/local/bin/rustfs --version    # rustfs 1.0.0-beta.1

# data volumes (4 per node) + log dir:
mkdir -p /opt/rustfs1 /opt/rustfs2 /opt/rustfs3 /opt/rustfs4 /opt/rustfs-logs
chown -R stackie:stackie /opt/rustfs1 /opt/rustfs2 /opt/rustfs3 /opt/rustfs4 /opt/rustfs-logs
```

## Config

RustFS is configured by an environment file, **not** by `provision.sh` (it is not
a template). Create `/etc/default/rustfs` on **every** node (identical content):

```ini
RUSTFS_ACCESS_KEY=stackie
RUSTFS_SECRET_KEY=<SHARED_PASSWORD>
RUSTFS_VOLUMES=http://stackie{1...3}:9000/opt/rustfs{1...4}
RUSTFS_ADDRESS=:9000
RUSTFS_CONSOLE_ENABLE=true
RUSTFS_CONSOLE_ADDRESS=:9001
RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true
RUST_LOG=error
RUSTFS_OBS_LOG_DIRECTORY=/opt/rustfs-logs/
```

The `{1...3}` / `{1...4}` brace ranges are RustFS's own erasure-set expansion
syntax (all nodes get the identical string - do not per-node it). S3 API on
:9000, web console on :9001. `<SHARED_PASSWORD>` is the shared secret; it must
match the S3 secret in the rendered Spark/Flink/Gravitino configs (i.e.
`STACKIE_PASS` in `cluster.env`).

## systemd unit

Copy `systemd/rustfs.service` to `/etc/systemd/system/` on **every** node. It
runs as `stackie`, sources `/etc/default/rustfs`, **waits for stackie2:9000 and
stackie3:9000** before starting (`ExecStartPre` with `nc`), then runs
`rustfs server $RUSTFS_VOLUMES`. High fd/proc limits, `OOMScoreAdjust=-1000`,
logs to `/opt/rustfs-logs/`.

```bash
cp docs/migration/systemd/rustfs.service /etc/systemd/system/
systemctl daemon-reload
systemctl enable --now rustfs     # live unit is enabled (boot-start)
```

Because every node waits for its peers, start them close together (or start
stackie2/3 first, then stackie1).

## Bootstrap (one-time)

Create the buckets the pipeline uses (`stackie`, and `tpcds` if running the
TPC-DS lakehouse work). Use any S3 client pointed at the endpoint, e.g. the
AWS CLI or MinIO `mc`:

```bash
# AWS CLI example (creds = stackie / <SHARED_PASSWORD>):
aws --endpoint-url http://stackie1:9000 s3 mb s3://stackie
aws --endpoint-url http://stackie1:9000 s3 mb s3://tpcds
```

## Verify

```bash
systemctl is-active rustfs                 # active on all 3
ss -ltn | grep -E ':9000|:9001'            # S3 + console listening
aws --endpoint-url http://stackie1:9000 s3 ls        # lists buckets
tail -n 20 /opt/rustfs-logs/rustfs-err.log           # no erasure/quorum errors
# console UI: http://stackie1:9001
```

## Pitfalls

- **All 3 nodes required.** The `ExecStartPre` peer-wait means a lone node hangs
  in "starting" until its peers answer on :9000. Quorum needs the full erasure set.
- **`nc` must be installed** (`netcat-openbsd`) or `ExecStartPre` never succeeds.
- **Console binds :9001** on every node - do not put another service on 9001
  (Gravitino deliberately uses 9181, not 9001, for this reason).
- Secret in `/etc/default/rustfs` is plaintext; set a fresh `<SHARED_PASSWORD>`
  per cluster and keep it in sync with `cluster.env`.
