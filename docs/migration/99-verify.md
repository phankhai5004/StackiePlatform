# 99 - Verify (end-to-end health + smoke test)

Run after Phase D (`bash cluster/bringup.sh start`). This confirms every service
is healthy and the pipeline works end-to-end on the new cluster.

## Fast status sweep

```bash
bash cluster/bringup.sh status
```

Expect, per node: `kafka`, `doris-fe` (stackie1) / `doris-be` (stackie2/3),
`rustfs`, `grafana-server` (stackie1), `chrony` all `active`; Spark
master/worker + Flink JM/TM shown `up` where they belong; Gravitino `http=200`.

## Port-listen matrix

| Service | Host | Port(s) | Check |
|---------|------|---------|-------|
| chrony | all | 123/udp | `chronyc sources` (clients) |
| Kafka | all | 9092, 9093 | `ss -ltn \| grep -E ':9092\|:9093'` |
| Doris FE | stackie1 | 8030, 9030, 9020, 9010 | `ss -ltn \| grep -E ':9030\|:8030'` |
| Doris BE | stackie2/3 | 9060, 9050, 8040, 8060 | `ss -ltn \| grep -E ':9060\|:9050'` |
| RustFS | all | 9000, 9001 | `ss -ltn \| grep -E ':9000\|:9001'` |
| Spark | stackie1 | 7077, 8090; workers 8091 | `ss -ltn \| grep -E ':7077\|:8090'` |
| Flink | stackie1 | 6123, 8081 | `curl -s stackie1:8081/overview` |
| Grafana | stackie1 | 3000 | `curl -s stackie1:3000/api/health` |
| Gravitino | stackie1 | 9181 | `curl -s stackie1:9181/iceberg/v1/config` |

## Per-service functional checks

```bash
# names resolve to the new IPs
getent hosts stackie1 stackie2 stackie3

# Kafka: topics exist
/opt/kafka/bin/kafka-topics.sh --bootstrap-server stackie1:9092 --list   # ufms.telemetry[.acc]

# Doris: version + backends alive
mysql -h stackie1 -P 9030 -u root -p'<SHARED_PASSWORD>' -e "SELECT current_version()"
mysql -h stackie1 -P 9030 -u root -p'<SHARED_PASSWORD>' -e "SHOW BACKENDS\G"   # 2 BEs, Alive=true

# RustFS: buckets
aws --endpoint-url http://stackie1:9000 s3 ls

# Flink: 12 slots total (3 TMs x 4)
curl -s stackie1:8081/overview | python3 -c 'import sys,json; print("slots-total", json.load(sys.stdin)["slots-total"])'

# Grafana: health
curl -s stackie1:3000/api/health

# stream_load round-trip (needs the venv + Doris tables)
uv run python -c "from stackie.common import stream_load; print(stream_load('bench_results', []))"
```

## End-to-end smoke (deterministic accuracy path)

From `docs/CLUSTER.md` §5. Confirms Kafka -> engine -> sketches -> Doris agrees
with the exact oracle across all three engines:

```bash
uv run python bench/extract_medium_sorted.py    # if data/medium_sorted absent
uv run python bench/oracle_build.py --slice medium
ACCURACY=1 WARM_UP_S=20 STEADY_STATE_S=150 SMOKE_ALGOS="exact ss" \
  SMOKE_ENGINES="python spark flink" bash bench/run.sh --sweep smoke --accuracy
```

Expect P@K = 1.0 / ARE = 0.0, identical across engines.

## Security baseline

```bash
bash cluster/check_infection.sh    # on each node; exit 0 = clean
```

Confirms no Kinsing/kdevtmpfsi artifacts, SSH password auth off, C2 iptables DROP
rules present, airflow locked.

## If something is down

- **Kafka broker won't join:** cluster.id mismatch or a node's controller
  unreachable. Reformat with the shared id (`02-kafka.md`); ensure all 3 up.
- **Doris BE `Alive=false`:** swap still on, `vm.max_map_count` too low, or wrong
  `priority_networks`. See `00-prerequisites.md` §5-6 and `03-doris.md`.
- **RustFS stuck "starting":** peer not reachable on :9000 (ExecStartPre waits) or
  `nc` missing. Start all 3 together.
- **Flink < 12 slots:** a TM failed to start (metaspace/managed memory). Keep TM
  `process.size >= 4096m`. `restart-strategy.type: none` means failed jobs don't
  auto-recover - resubmit.
- **Grafana login fails:** admin user is `stackie`, not `admin` (`07-grafana.md`).
- **Gravitino 500s:** MariaDB backend not provisioned / unreachable
  (`08-gravitino.md`).
