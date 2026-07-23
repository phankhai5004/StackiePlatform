# 03 - Apache Doris 4.0.5 (FE + BE)

**Role:** analytical sink + serving store (MySQL protocol on 9030, HTTP Stream
Load on 8030). Source table `stackie.gps_raw`; thesis sink tables live in the
`ufms` database.

**Nodes:** FE on **stackie1**; BE on **stackie2** and **stackie3** (classic
integrated mode).
**Version:** 4.0.5-rc01 (verify with `SELECT current_version()` after start -
there is no version file on disk).
**Dependencies:** Java 17; swap OFF + sysctl/ulimits on BE nodes (see
`00-prerequisites.md` steps 5-6).

## Install

Download the Doris 4.0.5 binary release from the official download page
(<https://doris.apache.org/download>) and unpack to `/opt/doris` on the relevant
nodes. The tarball expands to a tree with `fe/`, `be/`, and `ms/` subdirectories:

```bash
cd /opt
# fetch the 4.0.5 x64 binary tarball from the Doris download page, then:
tar xzf apache-doris-4.0.5-*-bin-x64.tar.gz
rm -rf /opt/doris && mv apache-doris-4.0.5-*-bin-x64 /opt/doris
mkdir -p /opt/doris/be/storage /opt/doris/fe/doris-meta
chown -R stackie:stackie /opt/doris
```

- On **stackie1** you only need `fe/` populated (FE runs here).
- On **stackie2/3** you need `be/` populated (BE runs there).

> **`ms/` (meta-service) is not used.** It belongs to Doris's compute-storage
> *decoupled* mode. This cluster runs the classic **integrated FE+BE** mode
> (`storage_root_path` is local disk), and `bringup.sh` starts only FE + BE. Skip
> `ms/` unless you deliberately switch to decoupled mode (which also needs
> FoundationDB).

## Config

`provision.sh` renders both configs from `cluster/templates/doris/`:

- `fe.conf.tmpl` -> `/opt/doris/fe/conf/fe.conf` on stackie1, filling
  `@@FE_PRIORITY_NETWORK@@` = `STACKIE1_IP/32`.
- `be.conf.tmpl` -> `/opt/doris/be/conf/be.conf` on stackie2/3, filling
  `@@BE_PRIORITY_NETWORK@@` = that node `IP/32` and `@@DORIS_BE_MEM_LIMIT@@`.

Key FE values: `http_port=8030`, `rpc_port=9020`, `query_port=9030`,
`edit_log_port=9010`, `arrow_flight_sql_port=8070`, JVM `-Xmx1536m`.

Key BE values: `be_port=9060`, `webserver_port=8040`,
`heartbeat_service_port=9050`, `brpc_port=8060`, `arrow_flight_sql_port=8050`,
`storage_root_path=/opt/doris/be/storage`, `mem_limit=<from cluster.env>`, jemalloc
profiling on, `AWS_EC2_METADATA_DISABLED=true`.

**`mem_limit`:** set `DORIS_BE_MEM_LIMIT` in `cluster.env`. The live value is
`7G`; on 15 GiB nodes up to `9G` is fine but leave headroom for Spark/Kafka.
Changing it requires a BE restart.

## systemd units

Copy from this directory:

- `systemd/doris-fe.service` -> `/etc/systemd/system/` on **stackie1**
- `systemd/doris-be.service` -> `/etc/systemd/system/` on **stackie2/3**

> `doris-be.service` is **net-new** - the old cluster had only a FE unit even
> though `bringup.sh` calls `systemctl start doris-be`. The BE unit here mirrors
> the FE unit (Type=forking, `start_be.sh --daemon` / `stop_be.sh`, `DORIS_HOME`,
> `JAVA_HOME`, `LimitNOFILE=655350`, User=stackie).

```bash
# stackie1:
cp docs/migration/systemd/doris-fe.service /etc/systemd/system/
# stackie2/3:
cp docs/migration/systemd/doris-be.service /etc/systemd/system/
systemctl daemon-reload
```

## Bootstrap (one-time, fresh cluster)

1. Start FE: `systemctl start doris-fe` on stackie1, wait ~10s.
2. **Register the BEs** against the FE (via MySQL client on 9030):
   ```sql
   ALTER SYSTEM ADD BACKEND "stackie2:9050";
   ALTER SYSTEM ADD BACKEND "stackie3:9050";
   ```
3. Start BE on stackie2/3: `systemctl start doris-be`.
4. **Set the root password** to `<SHARED_PASSWORD>`:
   ```sql
   SET PASSWORD FOR 'root' = PASSWORD('<SHARED_PASSWORD>');
   ```
5. **Create databases + tables.** Schemas (columns, key/partition/bucketing) are
   documented in `CLAUDE.md` under "Doris schemas":
   - `stackie.gps_raw` (source; `x`=lon, `y`=lat, `datetime`=epoch-seconds BIGINT).
   - `ufms.*` sink tables: `topk_oracle`, `topk_cells`, `bench_results`,
     `cost_results`, the domain tables (`hot_cells`, `route_traffic`, `bus_stops`,
     `bus_routes`), and live tables (`live_cells`, `live_metrics`).

   `bench/oracle_build.py` and `bench/bus_domain_analysis.py` create several of
   these tables on first run; `stream_load()` targets must exist first.

## Verify

```bash
systemctl is-active doris-fe      # stackie1
systemctl is-active doris-be      # stackie2/3
mysql -h stackie1 -P 9030 -u root -p'<SHARED_PASSWORD>' -e "SELECT current_version()"
mysql -h stackie1 -P 9030 -u root -p'<SHARED_PASSWORD>' -e "SHOW BACKENDS\G"   # 2 alive, Alive=true
curl -s http://stackie1:8030/api/health    # FE HTTP / Stream Load endpoint
```

## Pitfalls

- **Swap must be OFF on BE nodes** and `vm.max_map_count>=2000000`, or BE refuses
  to start / gets OOM-killed.
- **`priority_networks` must be that node's own `/32`**, or FE/BE bind the wrong
  interface and heartbeats fail. `provision.sh` sets this correctly per node.
- Version is not on disk; confirm via `SELECT current_version()`.
- The `bench_results_contaminated_20260609` archive table (if migrating data) is
  intentionally kept separate - do not merge it into the clean `bench_results`.
