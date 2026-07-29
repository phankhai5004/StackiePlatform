# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this repo is

Thesis (DATN) on streaming GPS anomaly detection over UFMS bus telemetry. The repo is an exploratory scratchpad — Jupyter notebooks + standalone Python scripts that ingest, decode, stage, and analyze GPS data against a 3-node cluster (`stackie1`/`stackie2`/`stackie3`). The full experiment design lives in `4_angles.md` (4 benchmark angles comparing PySpark Structured Streaming, PyFlink DataStream, and a Python+confluent-kafka baseline).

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
cluster/            # ops + IR: live_demo.sh, check_infection.sh, grafana_*.json, chrony/
thesis_report/      # LaTeX thesis (pdflatex; chapters/main/)
docs/               # planning docs (4_angles.md, *_PLAN.md, thesis_req.md …)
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
- Jupyter: `bash start-jupyter.sh` — sets `JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64`, `SPARK_HOME=/opt/spark`, `KAFKA_HOME=/opt/kafka`, `DORIS=/opt/doris`, then launches `jupyter lab` on `0.0.0.0` from the project venv. Use this entry point — `PATH` setup matters for Spark/Kafka CLIs in notebook cells.

## Cluster topology (assume already running)

- **Hardware** (re-verified 2026-07-29 via `lscpu` on all three nodes): each node **8 vCPU** (Intel Xeon Gold 6148 @ 2.40 GHz), **15 GiB RAM** (NOT 32 GB as previously documented), 500 GB SSD. An earlier "16 vCPU" figure was wrong; the thesis' 8 vCPU / 3 × 7 = 21 Spark cores is correct. Public IPs: stackie1=103.75.183.3, stackie2=103.75.183.9, stackie3=103.245.237.17.
- **Time sync**: chrony — stackie1 is local-stratum-8 server (no upstream reachable; firewall blocks UDP 123 returns), stackie2/3 are clients (offsets ~10–100 µs). Configs in `cluster/chrony/{server,client}.conf`. Only LAN coherence guaranteed; absolute UTC may drift — declare in thesis Threats to Validity.
- **Kafka** 4.1.2, 3-broker KRaft on `stackie1/2/3:9092`. Topic `ufms.telemetry` (12 partitions, replication 3, zstd). Config: `/opt/kafka/config/server.properties` per node. Cluster UUID `kkqHCIqLSD-9mCQNnPN_Qg`.
- **Doris** 4.0.5-rc01. FE on `stackie1:9030` (MySQL protocol), `stackie1:8030` (HTTP Stream Load). BE on stackie2+3. Creds `root` / `Stackie@DATN253`. BE `mem_limit` not explicitly set in `be.conf` → defaults to `auto` (~90% of 15 GiB ≈ 13.5 GiB). Idle RSS ~4–5 GiB. Recommended: set `mem_limit = 9G` to leave headroom for Spark/Kafka before D-test sustained bench (requires BE restart).
- **Spark** master on `stackie1:7077` (web UI 8090), workers on all 3 nodes (web UI 8091). Already running.
- **RustFS (S3-compatible)** at `stackie1:9000`. Bucket `stackie`. Creds `stackie` / `Stackie@DATN253`.
- **Flink** 1.20.1 at `/opt/flink`. JM on stackie1:8081, TMs on stackie1/2/3 (7 slots each = 21 total). Start: `/opt/flink/bin/start-cluster.sh`. State backend: hashmap (config), RocksDB configurable per-job.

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

Repeatable slices (filter `gps_raw` by `event_date`):

| Slice | Filter | Rows |
|---|---|---|
| small  | `event_date='2025-06-20'`, 5 vehicles | ~86 K |
| medium | `2025-06-16..2025-06-22`, 50 vehicles | 1,095,348 (CSV; ~1.78M was all-vehicles estimate) |
| large  | `2025-06-01..2025-06-30` | ~30 M+ |

## Spark session helper

`utils.py` defines `get_spark(app_name)` and `get_sedona()`. The session is pre-configured for the cluster: Doris catalog `doris` (FE `stackie1:8030`, query 9030, creds embedded), RustFS S3A endpoint `stackie1:9000` with path-style access, and `spark.pyspark.{driver,}python = sys.executable` so all nodes share the same venv path. The `SPARK_JARS_PACKAGES` list (Sedona 1.9.0, spark-doris-connector 26.0.0 for Spark 3.5, mysql-connector-j 9.7.0, hadoop-aws 3.3.4) is **defined but the `.config("spark.jars.packages", …)` line is commented out** — the cluster has the jars pre-installed. Re-enable the line if running against a fresh Spark.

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
- `bench/bus_domain_analysis.py` — builds the 4 domain Doris tables + 3 static map figures (`thesis_report/graphics/Domain/`). NOTE: Doris counts VARCHAR length in **bytes**; Vietnamese UTF-8 is multibyte, so route/operator cols are `VARCHAR(512)` and strings truncated to `[:170]`.
- `bench/viz_*.py` — figure generators; most read `bench_results`/`cost_results` from Doris and write to `thesis_report/graphics/`.
- pkill safety: never `pkill -f` on patterns that match the harness's own command line (`bench/run.sh`, `s1f s2fsafe`, pidfile names) — it kills the controlling shell. Kill by PID from pidfiles, or use a bracket trick (`[b]ench`).

## Live demo pipeline (Kafka→Spark→Doris→Grafana, real-time)

`cluster/live_demo.sh {start|stop|status|restart}` orchestrates a wall-clock demo: a looping `PRODUCER_REALTIME=1` producer over `data/medium` plus `engines/spark/live_demo.py` (processing-time micro-batch, default trigger 5 s). Each batch aggregates by H3 cell → `stream_load` into `live_cells` (ts, cell_id, lat, lon, cnt, n_vehicles, avg_speed) and one summary row into `live_metrics` (events, active_vehicles, ingest_lag_ms, top_cell). Tune with `RATE=`/`TRIGGER=`. Logs in `result/live/`.

## Grafana

Server on `stackie1:3000` (start: `systemctl start grafana-server`). **Admin user is `stackie` (configured `admin_user` in `/etc/grafana/grafana.ini`), NOT `admin`** — reset with `grafana-cli --homepath /usr/share/grafana --config /etc/grafana/grafana.ini admin reset-admin-password '<pw>'`, then log in as `stackie`. Doris is added as a **MySQL** datasource (uid `afovk56y8d62oe`, url `stackie1:9030`, db `ufms`, user `root`). Dashboard JSON checked in under `cluster/`: `grafana_bus_domain_dashboard.json` (uid `bus-domain-hcmc`, static domain maps) and `grafana_realtime_dashboard.json` (uid `bus-realtime`, 5 s auto-refresh off `live_cells`/`live_metrics`). Geomap panels use `markers` (sized circles), not `heatmap` — heatmap renders too faint at this zoom.

## Thesis report (`thesis_report/`, LaTeX)

`hcmut-thesis.cls`, root file `thesis.tex`, chapters under `chapters/main/` (`overview`, `domain`, `methodology`, `sys-design`, `architecture`, `technology_stack_main`, `explanation_main`, `eval` — the big 1.3k-line eval chapter — `discussion`). Build: `pdflatex thesis` → `bibtex thesis` → `pdflatex thesis` ×2 (run from inside `thesis_report/`). Figures live in `graphics/<Area>/`; reference as `graphics/Domain/foo.png`. Dask was removed from the study — three engines only (Spark, Flink, Python). House style after the humanizer pass: no em/en dashes in prose (a literal `---` only survives as a table "no data" cell), straight quotes only.

## Cluster ops & security

`cluster/check_infection.sh` — IoC scanner for the 2026-06-09 Kinsing cryptominer incident (kdevtmpfsi/kinsing procs, deleted-binary exes, malicious cron, C2 connections, hardening regressions). Run it periodically; the incident entered via SSH brute-force and iptables hardening + `netfilter-persistent` is in place. Doris requires **swap OFF** (left disabled on stackie2/3). The shared credential `Stackie@DATN253` is reused across Doris/RustFS/Grafana — rotating it is an outstanding hardening item.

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

- Credentials and node hostnames (`stackie1`, etc.) are checked in across `utils.py`, `ingest/upload_to_s3.py`, `ingest/duckdb_s3.py`, `ingest/debug_s3.py`. This is a private thesis cluster — don't refactor them into env vars unless asked.
- When writing new code that reads telemetry, always use `x`/`y`/`datetime` column names (not `lon`/`lat`/`ts`) to match `gps_raw` and keep joins working.
- Thesis benchmark outputs go to `results/<angle>/<engine>/<run_id>.csv` per `4_angles.md`; the current `result/` directory holds preliminary artifacts (e.g. `summary_spark.csv`).
- The Doris MySQL port is 9030; HTTP Stream Load is 8030. Bulk inserts use Stream Load with ~1 s batch flush, never per-row inserts.
