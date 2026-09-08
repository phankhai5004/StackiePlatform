# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

Thesis (DATN) on streaming GPS anomaly detection over UFMS bus telemetry. The repo is an exploratory scratchpad — Jupyter notebooks + standalone Python scripts that ingest, decode, stage, and analyze GPS data against a cluster. The live cluster is the 6-node **bd** deployment (`bd-1`…`bd-6`); the old 3-node `stackie1/2/3` machines are retired and kept only as a rollback path. `stackie1/2/3` survive on bd as `/etc/hosts` aliases so hardcoded hostnames keep resolving. The full experiment design lives in `4_angles.md` (4 benchmark angles comparing PySpark Structured Streaming, PyFlink DataStream, and a Python+confluent-kafka baseline).

`README.md` is empty. `docs/4_angles.md` is the authoritative design doc.

## Repository layout (reorganized)

```
src/stackie/        # the installed package (editable via `uv sync`); import as `stackie.*`
  common.py         #   central config + helpers (KAFKA/DORIS consts, stream_load, get_windows…)
  utils.py          #   get_spark()/get_sedona() cluster session
  ufms_pb2.py       #   generated protobuf bindings (do not hand-edit)
  sketches/         #   make_sketch(algo,k,eps): ss/mg/cms/lc/exact  → import stackie.sketches
engines/            # the streaming engines / workload generators
  spark/            #   topk.py (benchmark), live_demo.py (real-time demo)
  flink/            #   topk.py (PyFlink) + java/topkj.jar (native-JVM, the one used)
  dask/  python/    #   dask topk; python/ = confluent-kafka single-process baseline
  producer/         #   producer.py (Kafka producer: --csv-dir | --ordered-dir | --slice)
  oracle/           #   generate_oracle.py → topk_oracle exact ground truth
bench/              # benchmark harness (run.sh, oracle_build, compute_metrics, viz_*, extract_*)
cost/               # cost-model analysis + figures
dashboard/          # live_app.py (Streamlit + pydeck H3HexagonLayer)
ingest/             # S3/parquet/decode scripts (to_use, upload_to_s3, duckdb_s3, debug_s3, *.ipynb)
cluster/            # ops + IR: cluster.env (source of truth), provision.sh, bringup.sh,
                    #   install_gravitino.sh, install_metabase.sh, migrate_doris_db.py,
                    #   stackie-metabase.service, live_demo.sh, check_infection.sh,
                    #   grafana_*.json, templates/, chrony/
capstone_thesis/    # LaTeX thesis, current build (xelatex+biber; template migration, see below)
thesis_report/      # pre-migration LaTeX build (pdflatex+bibtex), left untouched, still builds
docs/               # planning docs + cluster runbooks (BD_CLUSTER.md = live infra,
                    #   CLUSTER.md + migration/ = the retired stackie cluster,
                    #   4_angles.md, *_PLAN.md, thesis_req.md …)
notebooks/          # exploratory notebooks (test_*, vehicle_route_spark)
archive/            # superseded one-off scripts (simulate_*, sketches_demo, benchmark_compare)
data/ results/ result/   # git-ignored (large CSVs, benchmark outputs)
```

**Imports:** core modules are the `stackie` package (`from stackie.common import …`, `from stackie.sketches import make_sketch`). It is editable-installed into the **shared** `.venv` by `uv sync`, so Spark/Flink workers (same venv path on all nodes) import it directly — the old `addPyFile`/zip-shipping hacks were removed. Run `uv sync` once after cloning. `pyproject.toml` has the `hatchling` build-system + `packages = ["src/stackie"]`.

## Knowledge graph (graphify)

`graphify-out/` (git-ignored) holds a [graphify](https://github.com/sponsors/safishamsi) knowledge graph of the repo: `graph.html` (interactive), `graph.json`, `GRAPH_REPORT.md`, plus an extraction `cache/`. Built from AST (code) + semantic extraction of docs + `thesis.pdf`; the vendored `tpcds/` suite is excluded. Rebuild with `/graphify .` (incremental: `/graphify . --update`), or query the existing graph with `/graphify query "<question>"`. Do not commit `graphify-out/`.

## Environment

- Python 3.12, managed with `uv` (`pyproject.toml` + `uv.lock`). Venv at `.venv/`.
- Install / sync: `uv sync`. Run scripts via `uv run python <file>` or the venv interpreter directly.
- Jupyter: `bash start-jupyter.sh` — sets `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`, `SPARK_HOME=/opt/spark`, `KAFKA_HOME=/opt/kafka`, `DORIS=/opt/doris`, then launches `jupyter lab` on `0.0.0.0` from the project venv. Use this entry point — `PATH` setup matters for Spark/Kafka CLIs in notebook cells. **The `/opt/*` paths are stackie-era**; on bd the equivalents are `/home/hpcc/stackie/{spark,kafka,doris}`, so override `SPARK_HOME`/`KAFKA_HOME` when running there.
- **On bd, `uv sync` hangs** (network stall on the ~300 MB pyspark wheel) and numpy 2.x crashes on the KVM CPU. Build a minimal venv instead: `uv venv --python 3.12 .venv && uv pip install h3 confluent-kafka pymysql requests "numpy<2" "pandas<2.2" pyarrow boto3 && uv pip install -e . --no-deps`. pyspark comes from `SPARK_HOME`, not the venv.

## Cluster topology (assume already running)

**`docs/BD_CLUSTER.md` is the authoritative as-built reference** (node/role/port/version matrix, tenancy rules, health checks, gotchas). Summary:

- **Nodes**: bd-1 `10.1.11.5` … bd-6 `10.1.11.10`, all **8 vCPU / 15 GiB RAM / 49 GB disk**, Ubuntu 22.04, LAN-only (reachable over the OpenVPN tunnel). Compat aliases: `stackie1`→bd-2, `stackie2`→bd-3, `stackie3`→bd-4. A reboot wipes `/etc/hosts`; `add-host.service` + an `@reboot` cron re-append the aliases. Prefer IPs in new code.
- **Shared platform**: bd is a live HPCC k8s data-platform and we are tenants. **bd-1 carries none of our services** (it is the k8s control plane). The platform also runs its own RustFS (9000/9001, every node) and its own `spark-worker.service` on bd-2…6, so CPUs are oversubscribed — benchmark only when it is idle. Our units are `stackie-`-prefixed and our software lives under **`/home/hpcc/stackie/`** (never `/opt`), running as `hpcc`. Check `ls /etc/systemd/system/*.service` + `ss -tlnp` before claiming any unit name or port.
- **Kafka** 4.1.2, 3-broker KRaft on bd-2/3/4:9092 (unit `kafka`). Topics `ufms.telemetry` (12 partitions, RF 3, zstd) + `ufms.telemetry.acc`. Cluster UUID `kkqHCIqLSD-9mCQNnPN_Qg`.
- **Doris** 4.0.5. FE on bd-2 (`10.1.11.6:9030` MySQL, `:8030` Stream Load, unit `doris-fe`); **4 BEs** on bd-3/4/5/6 (unit `doris-be`, `mem_limit 7G`). Creds `root` / `Stackie@DATN253`. **BE must be the `noavx2` build** — bd CPUs expose no AVX2 and the stock binary dies with SIGILL and no application log.
- **Spark** 3.5.8. Master on bd-2 (`spark://stackie1:7077`, UI 8090, unit `stackie-spark-master`); workers on bd-3/4/5/6 (unit `stackie-spark-worker`), 6 cores / 9 GiB each = **24 cores / 36 GiB**.
- **Gravitino** 1.2.1 Iceberg REST catalog on bd-2:9181 (unit `stackie-gravitino`), backed by MariaDB on bd-2 (db `gravitino_iceberg`). Started only for the lakehouse profile; a `failed` state after a stop is cosmetic (its stop script exits 143).
- **S3**: the platform's RustFS at `10.1.11.6:9000`, path-style. Our bucket is **`stackie-thesis`** (prefixes `lakehouse/`, `shared/`), creds `rustfsadmin` / `1234abcd`. Other buckets on that endpoint belong to other tenants.
- **Metabase** v0.62.1 on bd-6:4000 (unit `stackie-metabase`, Java 21), app DB = local PostgreSQL 16 (`postgresql@16-main`, db `metabaseappdb`). Not managed by `bringup.sh` — always on.
- **Not deployed on bd**: Flink (thesis is Spark-only), Grafana (Metabase replaced it), our own RustFS, chrony (`USE_CHRONY=0`; the platform runs systemd-timesyncd).
- **Bring-up**: `bash cluster/bringup.sh {start|stop|status} [lambda|lakehouse|all]` from a host with root SSH to all bd nodes. Config is rendered from `cluster/cluster.env` by `cluster/provision.sh`.
- **No route bd → stackie** (even by public IP). Cross-cluster transfers relay through the workstation; `cluster/migrate_doris_db.py` does that for a whole Doris database.
- *(retired)* stackie1=103.75.183.3, stackie2=103.75.183.9, stackie3=103.245.237.17 — 8 vCPU Xeon Gold 6148 / 15 GiB / 500 GB, Kafka+Doris+Spark+Flink under `/opt`, chrony (stackie1 = local-stratum-8 server). All thesis benchmark figures were measured there; `docs/CLUSTER.md` + `docs/migration/` document it.

## Doris schemas (critical conventions)

Source-of-truth table: `stackie.gps_raw` — ~1B rows, Jan–Jun 2025. Columns:

```
vehicle VARCHAR, event_date DATE, datetime BIGINT (epoch SECONDS — not ms, confirmed 2026-05-29),
driver, speed DOUBLE, x DOUBLE, y DOUBLE, z, heading,
ignition/aircon/door_up/door_down/sos/working BOOL, analog1/2 DOUBLE
```

**`x` = longitude, `y` = latitude** — NOT the GIS standard order. Every spatial join, Sedona call, or external GIS export must remap accordingly. `datetime` is epoch-seconds BIGINT (confirmed by FROM_UNIXTIME query 2026-05-29), not a SQL timestamp.

`ufms` DB holds the thesis sink tables (created 2026-05-15): `anomalies`, `features`, `eta_pred`, `driver_score`, `anomalies_gt`, `anomalies_online_spark`, `anomalies_online_flink`, `anomalies_oracle`, `late_events`, `bench_results`. See `4_angles.md` for the per-angle role of each table.

The **active thesis is top-K busy-cell detection** (heavy-hitter sketches over H3 res-8 cells), not the earlier anomaly-detection framing. Its `ufms` tables:
- `topk_oracle` — exact ground-truth top-K per sliding window (built by `bench/oracle_build.py`).
- `topk_cells` — streaming engine output (`engine`, `algo`, `run_id`, `window_end`, `rank`, `cell_id`, `approx_cnt`, `latency_ms`); written by the Spark/Flink jobs via Stream Load.
- `bench_results` — per-run accuracy/throughput metrics. `bench_results_contaminated_20260609` (522 rows) is the **archived contaminated run** (cryptominer present during May22–Jun7); keep it, do not delete or merge into the clean re-run.
- `cost_results` — measured per-run cost-instrumentation figures.
- Domain-analysis tables (built by `bench/bus_domain_analysis.py`): `hot_cells`, `route_traffic`, `bus_stops`, `bus_routes`.
- Live-demo tables (written by `engines/spark/live_demo.py`): `live_cells`, `live_metrics`.

`bus_ops` is a **separate database, not part of the thesis pipeline**: 27 tables + 7 views (`raw_gps`, `stop_times`, `fact_stop_event`, `schedules`, the `dim_*`/`star_*`/`v_*` star-schema layer, ~3.07 M rows). Every saved Metabase question reads it. Migrated stackie → bd on 2026-08-02 with `cluster/migrate_doris_db.py`; do not drop it.

Repeatable slices (filter `gps_raw` by `event_date`):

| Slice | Filter | Rows |
|---|---|---|
| small  | `event_date='2025-06-20'`, 5 vehicles | ~86 K |
| medium | `2025-06-16..2025-06-22`, 50 vehicles | 1,095,348 (CSV; ~1.78M was all-vehicles estimate) |
| large  | `2025-06-01..2025-06-30` | ~30 M+ |

## Spark session helper

`utils.py` defines `get_spark(app_name)` and `get_sedona()`. The session is pre-configured for the cluster: Doris catalog `doris` (FE `stackie1:8030`, query 9030, creds embedded), RustFS S3A endpoint `stackie1:9000` with path-style access, and `spark.pyspark.{driver,}python = sys.executable` so all nodes share the same venv path. On bd the S3 credentials are the **platform's** RustFS account, not the shared Doris password — `S3_ACCESS_KEY` defaults to `rustfsadmin` and `S3_SECRET` is read from the environment (`export S3_SECRET=…`), never hardcoded. Our bucket is `stackie-thesis`. The `SPARK_JARS_PACKAGES` list (Sedona 1.9.0, spark-doris-connector 26.0.0 for Spark 3.5, mysql-connector-j 9.7.0, hadoop-aws 3.3.4) is **defined but the `.config("spark.jars.packages", …)` line is commented out** — the cluster has the jars pre-installed. Re-enable the line if running against a fresh Spark.

Always use `findspark.init()` before importing PySpark (already done in `utils.py` / `ingest/debug_s3.py`).

## Streaming benchmark pipeline (thesis core)

Central config + shared helpers live in `common.py`: `KAFKA_BOOTSTRAP`, `KAFKA_TOPIC=ufms.telemetry`, Doris connection consts, `WINDOW_SIZE_S=300`/`SLIDE_SIZE_S=10`/`WATERMARK_S`/`K=10`, the `SLICES` dict, `get_windows()`, `ts_to_dt()`, and `stream_load(table, rows)` (HTTP Stream Load that re-sends auth on the FE→BE 307 redirect). Import config from `common.py`, not by hardcoding.

- `sketches/` — the five heavy-hitter algorithms behind `make_sketch(algo, k, epsilon)`: `space_saving` (ss), `misra_gries` (mg), `count_min` (cms), `lossy_counting` (lc), `exact`. All expose `.update(key)` and `.topk(k)`.
- `engines/producer/producer.py` — Kafka producer. `--csv-dir data/<slice>` (fast, threaded, one thread per `part-*.csv`) or legacy `--slice` (live Doris SSCursor). Keys by `vehicle` → stable partition. `PRODUCER_REALTIME=1` rewrites `event_t` to wall-clock ingest time (needed for any real-time latency measurement; accuracy is meaningless in that mode).
- `engines/spark/topk.py` — PySpark Structured Streaming benchmark job. Driver-side sketch state keyed by `(window_start, window_end)`, emitted on watermark; `foreachBatch` → `stream_load("topk_cells", …)`.
- `engines/flink/topk.py` (PyFlink) and `engines/flink/java/topkj.jar` (native-JVM DataStream — the one actually used; PyFlink couldn't sustain the medium-slice fan-out through Beam).
- `engines/spark/live_demo.py` — processing-time live job (see Live demo below).

**spark-submit + venv:** the cluster's `spark-submit` defaults to system python (no `h3`/`requests`/`confluent-kafka`). Always run it with `PYSPARK_PYTHON` and `PYSPARK_DRIVER_PYTHON` set to `.venv/bin/python` so the H3 UDF and `stream_load` work on the workers. The jobs guard `import findspark` so they also run under bare `spark-submit`.

## Benchmark harness (`bench/`)

- **Re-benchmark (post message-ordering fix):** the accuracy sweeps must be re-run under the fixed deterministic pipeline. The runbook + resumable checkpoint system is `docs/REBENCH_PLAN.md` (START HERE), with progress derived from Doris via `bench/rebench_status.py` and a session narrative in `bench/rebench/JOURNAL.md`. Use the resumable sweeps `--sweep rebench-acc` (accuracy, `ACCURACY=1 RUN_TAG=ord`) and `--sweep rebench-perf` (`RUN_TAG=perf`); both skip cells already complete in `bench_results`. `RUN_TAG` prefixes `run_id`; filter figures with `aggregate.py`/`viz_thesis.py --run-prefix ord_`.
- `bench/run.sh` — the main harness (~600 lines). `run_single <engine> <algo> <eps> <run_id> …`, sweep functions `run_sweep_n_reps` (S1 ε-sweep, S2 algo-sweep, S3 engine-comparison; all Spark+Python), Flink phases `_run_s1f`/`s2fsafe`, and top-up phases to bring deficient cells to n=10. **Per-engine service isolation**: when benchmarking one engine the harness brings up only its services and shuts the others down (`spark_up`/`spark_down`/`flink_up`/`flink_down`) so an idle JVM doesn't steal RAM. `flink_up` polls `localhost:8081/overview` for ≥12 slots before proceeding. Flink TM needs ≥4G total (managed.size 1G floor).
- `bench/rerun_clean.sh` — driver that runs phases `all s1f s2fsafe` for the clean (post-cryptominer) re-run.
- `bench/oracle_build.py` → `topk_oracle`; `bench/compute_metrics.py` + `accuracy.sql` → P@K / ARE / Kendall-τ vs oracle → `bench_results`.
- `bench/domain_stats.py` — the **thesis Ch. 2** workload characterisation: per-vehicle cadence, consecutive-row repetition, daily growth, per-column cardinality → `graphics/Domain/domain_workload.pdf` + `results/domain_tables/*.csv`. Reuses the dense/sparse band thresholds from `build_shared_dataset.py` (do not retune them independently). `--from-csv` redraws without re-querying; `--host 10.1.11.6` for bd (the workstation's `stackie1` alias still points at the retired cluster). **Finding that corrected the thesis**: it is the *sparse* band that is idle-heavy and highly compressible (55% of consecutive rows repeat the previous position, vs 33% on dense), not the dense one; a rarely-reporting vehicle is mostly parked.
- `bench/bus_domain_analysis.py` — builds the 4 domain Doris tables + 3 static map figures. Reads `topk_oracle`, i.e. the **retired** top-K axis; its figures were cut from the thesis in the Ch. 2 rewrite and `graphics/Domain/domain_{hotcells_routes,top_routes,bus_stops}.png` are now unreferenced. Kept for the Doris tables. NOTE: Doris counts VARCHAR length in **bytes**; Vietnamese UTF-8 is multibyte, so route/operator cols are `VARCHAR(512)` and strings truncated to `[:170]`.
- `bench/viz_*.py` — figure generators; most read `bench_results`/`cost_results` from Doris and write to `thesis_report/graphics/` (copy the ones the active thesis chapters use into `capstone_thesis/graphics/` too, see below).
- pkill safety: never `pkill -f` on patterns that match the harness's own command line (`bench/run.sh`, `s1f s2fsafe`, pidfile names) — it kills the controlling shell. Kill by PID from pidfiles, or use a bracket trick (`[b]ench`).

## Live demo pipeline (Kafka→Spark→Doris→Streamlit, real-time)

`cluster/live_demo.sh {start|stop|status|restart|streamlit|streamlit-stop}` orchestrates a wall-clock demo: a looping `PRODUCER_REALTIME=1` producer over `data/medium_sorted` plus `engines/spark/live_demo.py` (processing-time micro-batch, default trigger 5 s). Each batch aggregates by H3 cell → spark-doris-connector write into `live_cells` (ts, cell_id, lat, lon, cnt, n_vehicles, avg_speed) and one summary row into `live_metrics` (events, active_vehicles, avg_speed, ingest_lag_ms, top_cell, top_lat, top_lon, top_cnt). Tune with `RATE=`/`TRIGGER=`/`CORES=`. Logs in `result/live/`.

**On bd** the pipeline runs from **bd-2** as `hpcc` (it holds the `data/` symlink to `/home/hpcc/stackie/data`) and the dashboard from **bd-6** (`http://10.1.11.10:8501`, next to Metabase). The script auto-detects the cluster: `/home/hpcc/stackie/spark` present → bd paths + `spark://10.1.11.6:7077` (by IP, since a reboot wipes the `stackie1` alias) and no `--packages` (bd's `spark/jars` already carries `spark-sql-kafka-0-10_2.12-3.5.8`); otherwise the old `/opt/spark` + `spark://stackie1:7077`. Everything is env-overridable (`SPARK_HOME`, `SPARK_MASTER`, `SPARK_PACKAGES`, `CHECKPOINT_DIR`, `STREAMLIT_HOST/PORT`).

Gotchas learned bringing this up on bd:
- The two Doris writes **must be `coalesce(1)`**. `createDataFrame` spreads a few-hundred-row batch over `defaultParallelism` (24), and the connector opens one Stream Load per partition at ~1 s each → 26 s batches against a 5 s trigger. Coalesced, a batch is ~8 s.
- Checkpoint dir is **user-scoped** (`/tmp/checkpoints-$(id -un)/live_demo`): `/tmp/checkpoints` on bd is root-owned from the platform benchmark runs, so a demo started as `hpcc` cannot mkdir under it.
- Spark's Kafka source does **not** commit offsets to the consumer group, so `kafka-consumer-groups.sh --describe --group live-demo-spark` tells you nothing (it hangs). Freshness signal is `live_metrics.ingest_lag_ms` (now − producer `emit_t`), normally 100-300 ms.
- `live_cells`/`live_metrics` are dynamically partitioned by day with **3-day retention** — the demo loops forever and this cluster dies of full disks.
- Capped at `--total-executor-cores 8` on purpose: bd runs the platform's own Spark workers on the same nodes.
- The dashboard's density scale is **fixed on purpose**: `DENSITY_MIN_RATE`/`DENSITY_MAX_RATE` (0.1–300 events/s per cell) with a `LogNorm`, colouring by `cnt / win_s` rather than raw counts. Do not "fix" it back to a per-refresh `Normalize(min, max)` — that recoloured unchanged cells on every tick and relabelled the legend. Log-spaced because density spans ~3.5 decades (60 s window: p50 22, p99 2101, max ~16k events). `DENSITY_MAX_RATE` is sized for `RATE=3000`; raise it proportionally for a faster producer.

## Metabase (the BI layer on bd)

`http://10.1.11.10:4000` (bd-6, VPN-only), unit `stackie-metabase`, **v0.62.1 pinned** — a newer jar migrates the app DB schema and breaks rollback. Runs on Java 21 (`/usr/lib/jvm/java-21-openjdk-amd64`, pinned by absolute path since bd's default is 17). App DB = local PostgreSQL 16 from PGDG, `metabaseappdb` / role `stackie`. Install root `/home/hpcc/stackie/metabase`. Admin login `stackie@email.com`. Managed with `cluster/install_metabase.sh {install|restore <dump>|repoint|start|stop|status}`.

Content: 127 questions / 17 dashboards / 6 collections, all reading the Doris DB `bus_ops` via the **mysql** driver at `10.1.11.6:9030`. Two other data sources fail health checks on purpose and always have — `Spark-test` (a dead minikube IP) and `postgres` (a Supabase instance whose credential is rejected); no card uses either.

`metabase_database.details` is plaintext JSON (no `MB_ENCRYPTION_SECRET_KEY` is set), so repointing a data source is a plain SQL `UPDATE`. A restart takes ~90 s: Metabase's notification worker throws on shutdown and the JVM waits for systemd's SIGKILL — that is normal, not a broken unit.

## Grafana (stackie only — not deployed on bd)

Server on `stackie1:3000` (start: `systemctl start grafana-server`). **Admin user is `stackie` (configured `admin_user` in `/etc/grafana/grafana.ini`), NOT `admin`** — reset with `grafana-cli --homepath /usr/share/grafana --config /etc/grafana/grafana.ini admin reset-admin-password '<pw>'`, then log in as `stackie`. Doris is added as a **MySQL** datasource (uid `afovk56y8d62oe`, url `stackie1:9030`, db `ufms`, user `root`). Dashboard JSON checked in under `cluster/`: `grafana_bus_domain_dashboard.json` (uid `bus-domain-hcmc`, static domain maps) and `grafana_realtime_dashboard.json` (uid `bus-realtime`, 5 s auto-refresh off `live_cells`/`live_metrics`). Geomap panels use `markers` (sized circles), not `heatmap` — heatmap renders too faint at this zoom.

## Thesis report (`capstone_thesis/`, LaTeX)

Migrated 2026-08-28 onto the HCMUT "Capstone Project / Thesis Defense" official template, built in
its own top-level directory, **`capstone_thesis/`** — not inside `thesis_report/`. Root file
`main.tex` (plain `report` class + `fontspec`/Times New Roman + `biblatex`), front matter under
`sections/` (`cover-page.tex`, `ins-signature.tex`, `decl-of-authen.tex`, `ack.tex`, `abstract.tex`,
`table-of-glossary.tex`, `contents.tex`, `references.tex`, `ref.bib`, `appendixes/`). Body content
is `\input` unchanged from `main.tex`: `overview` (Ch.1 Introduction), `methodology` (Ch.2
Preliminaries), `sys-design` (Ch.3 Related Work), `architecture` (Ch.4 System Design),
`serving-storage` (Ch.5 TPC-DS), `platform_intro`+`platform_results` (Ch.6 two-tier vs lakehouse),
`storage-internals` (Ch.7), `discussion` (Ch.8 Conclusion). The content toggles (`bdcluster`,
`deployment`, `tradeoffs`, `protocol`, `resilience`) were carried into `main.tex`'s preamble
verbatim (all still OFF, same rendered output as `thesis_report/thesis.pdf`) since
`chapters/main/*.tex` still uses `\resilonly`/`\protocolonly`/etc. inline. **Build requires XeLaTeX
or LuaLaTeX + biber** (`fontspec`+`biblatex`), not pdflatex/bibtex: `make build` from inside
`capstone_thesis/` runs `xelatex → biber → xelatex ×2`. Dask was removed from the study — three
engines only (Spark, Flink, Python). House style after the humanizer pass: no em/en dashes in
prose (a literal `---` only survives as a table "no data" cell), straight quotes only.

**This is a copy, not a move**, by explicit request: `thesis_report/` (the old `hcmut-thesis.cls`/
`thesis.tex` memoir-based build, `chapters/`, `graphics/`) is untouched, kept exactly as it was
pre-migration, and is still independently buildable with `pdflatex`/`bibtex` there. `capstone_thesis/`
duplicates the eight active chapter files and the `graphics/<Area>/` figures they reference
(`Architecture`, `OLAP`, `OverallArchitecture`, `Platform`, one file from `Technology Stack`); the
two copies will drift on future edits — when they disagree, treat `capstone_thesis/` as the live
one, since `thesis_report/` is the pre-migration snapshot.

## Cluster ops & security

`cluster/check_infection.sh` — IoC scanner for the 2026-06-09 Kinsing cryptominer incident (kdevtmpfsi/kinsing procs, deleted-binary exes, malicious cron, C2 connections, hardening regressions). Run it periodically; the incident entered via SSH brute-force and iptables hardening + `netfilter-persistent` is in place. Doris requires **swap OFF** on the BE nodes. The shared credential `Stackie@DATN253` is reused across Doris/Gravitino/Metabase — rotating it means editing code, since the literal is duplicated in `src/stackie/common.py`, `utils.py` and ~40 scripts. Outstanding hardening item.

**Disk exhaustion is the recurring failure mode — check free space first when a service misbehaves.** It has already killed two databases, both through an unrotated log. On stackie3, `metabase.log` reached 1.2 GB (`StandardOutput=append:`, no rotation), filled the disk, and crash-stopped Metabase's PostgreSQL with `PANIC: … No space left on device`; recovery then failed on the same error and Metabase served a dead app DB for five days, since `/api/health` answers either way. On stackie1 the disk hit 100% and Doris FE hung **indefinitely** in `waitForReady` — BDB JE refuses to open with under 1 GB free and logs that refusal every 10 s, eating what remains. bd nodes have only 12–24 GB free, so the risk is live. Recovery: free rotated logs only, never data (`rm /var/log/syslog.1`, `journalctl --vacuum-size=200M`, `truncate -s 0` a live-but-huge log, delete old `*.log.2026*`), then restart the wedged service.

## Other scripts

- `ingest/to_use.py` — decode base64-encoded UFMS protobuf shards under `/root/Downloads/base64/` into Parquet under `output/`. `MSG_TYPE` constant toggles `WayPoint` (msgType 100) vs `BusWayPoint` (msgType 102). Chunks at 500k rows/parquet. Depends on `ufms_pb2.py` (generated, do not hand-edit).
- `ingest/upload_to_s3.py` — distribute `output/*.parquet` across N folders in RustFS bucket `stackie`. Usage: `python upload_to_s3.py <num_folders>`.
- `ingest/duckdb_s3.py` — batch-download parquet from `s3://stackie/folder_{000,001,002}` and load into local `waypoints.duckdb`. `--batch N` controls files per temp dir (default 50).
- `ingest/debug_s3.py` — three-stage diagnostic: DuckDB single-file read, PyArrow→Spark `mapPartitions` for 10 files, then all files. Use when verifying S3 connectivity / schema.
- `ufms_pb2.py` — protoc-generated UFMS protobuf bindings; regenerate from upstream `.proto`, do not edit by hand.
- `checkpoint_dates.txt` — list of `event_date` values already processed end-to-end (resume marker for ingestion work).

## Notebooks (active workspaces)

- `insert_doris.ipynb` — load parquet/output into Doris via Stream Load / Spark connector.
- `inspect_parquet.ipynb` — schema/row-count sanity checks on parquet shards.
- `test_doris.ipynb`, `test_doris1.ipynb` — Doris connectivity / query smoke tests.
- `test_spark.ipynb` — Spark session + Doris catalog smoke tests.
- `vehicle_route_spark.ipynb` — Sedona-based route/route-matching work against `hcmc_bus_routes.gpkg`.

## Conventions specific to this repo

- Credentials and node hostnames (`stackie1`, etc.) are checked in across `utils.py`, `ingest/upload_to_s3.py`, `ingest/duckdb_s3.py`, `ingest/debug_s3.py`. This is a private thesis cluster — don't refactor them into env vars unless asked. The hardcoded `stackie1/2/3` names still resolve on bd through the `/etc/hosts` aliases; that is the whole reason the aliases exist. The one exception already refactored is the S3 secret (`S3_SECRET` env), because it belongs to the shared platform, not to us.
- When writing new code that reads telemetry, always use `x`/`y`/`datetime` column names (not `lon`/`lat`/`ts`) to match `gps_raw` and keep joins working.
- Thesis benchmark outputs go to `results/<angle>/<engine>/<run_id>.csv` per `4_angles.md`; the current `result/` directory holds preliminary artifacts (e.g. `summary_spark.csv`).
- The Doris MySQL port is 9030; HTTP Stream Load is 8030. Bulk inserts use Stream Load with ~1 s batch flush, never per-row inserts.
