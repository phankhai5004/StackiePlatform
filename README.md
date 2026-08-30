# StackiePlatform: Two-Tier Warehouse versus Lakehouse under Streaming Ingest

Benchmark platform and thesis for **Study stream data reception and analysis solutions
applicable to Bus GPS** (Specialized Project, HCMUT).

Authors: Phan Quốc Khải (2252339), Phan Hồng Quân (2252685).
Supervisors: Assoc. Prof. Thoại Nam, PhD. Diệp Thanh Đăng.

A streaming data platform must ingest a high-velocity event stream and serve it to
analytics. Its storage stage admits two designs: **two-tier**, where the engine writes into
a tightly coupled real-time OLAP warehouse, and **lakehouse**, where it writes into an open
table format on object storage that any engine can query in place. This project benchmarks
the two head to head on a real workload, with the streaming engine held fixed so that only
the storage layer differs.

## What is compared

| | Two-tier | Lakehouse |
|---|---|---|
| Store | Apache Doris 4.0.5 | Apache Iceberg 1.11.0 over Apache Parquet |
| Storage | warehouse backends | RustFS object storage (S3-compatible) |
| Catalog | inside Doris | Apache Gravitino Iceberg REST |
| Write path | spark-doris-connector | Iceberg Spark runtime |

Both legs are fed from one Apache Kafka 4.1.2 topic by symmetric Spark 3.5.8 Structured
Streaming jobs through each store's native connector, never a hand-rolled load path. The
physical layout is matched on both sides: day partitioning on a derived event-time column, a
shared `(vehicle, event_t)` sort order, and one explicitly fixed lz4 codec whenever footprint
is reported. What remains different is the store.

## Results

Streaming ingest, grid means across the four datasets, Spark-fed, raw pass-through:

| Metric | Doris | Iceberg | Winner |
|---|---|---|---|
| Commit rate @20 K input (rows/s) | 18.7-19.4 K | 18.7-19.4 K | tie |
| Commit rate @100 K ceiling (rows/s) | 24.7-28.7 K | 24.7-28.7 K | tie |
| Freshness p50 (s) | 3.4-4.8 | 8.2-11.2 | Doris |
| Query mean at 1 M rows | ~155 ms | ~6.4 s | Doris (41x) |
| Query mean at 10 M rows | ~895 ms | ~6.3 s | Doris (7x) |
| Read-under-write penalty | -24 to +114 ms | -140 to +4,200 ms | Doris |
| Footprint (B/row, lz4) | 9.4-11.3 | 16.7-20.5 | Doris (1.6-1.8x) |
| Schema change (ADD COLUMN) | 15-32 ms | 0.35-1.9 s | tie, both online |
| 90-minute longevity | auto-compacted | 12,668 files / 1,064 snapshots | Doris |

TPC-DS at scale factor 100 (959 M rows over 24 tables, lz4 on both engines) confirms the
pattern at decision-support scale:

| Metric | Doris | Iceberg/Spark |
|---|---|---|
| 99-query suite wall time | 114 s | 4,528 s |
| Worst-case query memory | 21.8 GiB | 225.8 GiB |
| On-disk footprint | 26.8 GiB | 32.2 GiB |

Throughput ties because the bottleneck is the Spark stage both legs share, not either sink.
Schema change ties because both formats treat an added nullable column as metadata. On every
metric that touches the store itself the warehouse wins, by an order of magnitude on the
query path. The lakehouse still keeps what it is chosen for, open files on cheap object
storage readable in place by any engine, so the two are best deployed as complements rather
than alternatives.

## Pipeline

```
UFMS GPS slices  ->  Kafka  ->  Spark Structured Streaming  ->  sink under test
   (CSV replay)     3-broker      (stateless pass-through,      |
                      KRaft        one row in, one row out)     |-- Doris (two-tier)
                                                                |
                                                                '-- Iceberg on RustFS
                                                                    + Gravitino catalog
```

## Workload

1.002 billion UFMS GPS events from 3,077 Ho Chi Minh City buses, January to June 2025,
replayed from pre-exported CSV as a size x cadence grid of whole-vehicle slices. Whole
vehicles are drawn in a deterministic order, so each vehicle's native sampling density is
preserved.

| Dataset | Rows | Vehicles | Median per-vehicle gap |
|---|---:|---:|---|
| dense-1M | 1,117,146 | 9 | 10 s |
| sparse-1M | 1,008,812 | 31 | 30 s |
| dense-10M | 10,045,107 | 72 | 10 s |
| sparse-10M | 10,006,063 | 292 | 30 s |

Crossing size against cadence isolates the two factors: every dataset-sensitive metric is
reported in all four cells, and each cell loads identical rows into both stores.

## Repository layout

```
src/stackie/    installable package: central config, Spark/Doris helpers, ufms_pb2
engines/        spark/ flink/ producer/  (lakehouse_sink.py is the parameterised sink)
bench/          benchmark harness: run_platform.sh, run_raw_*.sh, samplers, viz_platform.py
tpcds/          serving-layer study: ddl/ prep/ queries/ bench/ viz/ results/
cluster/        bringup.sh, provision.sh, install_*.sh, live_demo.sh, ops scripts
dashboard/      Streamlit live dashboard (pydeck H3 hexagons)
cost/           operational cost model and figures
ingest/         S3, parquet and protobuf ingestion scripts
docs/           design docs and cluster runbooks
notebooks/      exploratory notebooks
capstone_thesis/ LaTeX thesis, current build; main.pdf is the deliverable
thesis_report/  pre-migration LaTeX build, left untouched; still builds with pdflatex
```

## Environment

The reported measurements come from a three-node cluster of one coordinator and two workers,
8 vCPU and 15 GiB RAM per node (Intel Xeon Gold 6148 @ 2.40 GHz) on a 1 Gbps LAN, Ubuntu
24.04.4. All three nodes run a Kafka broker in KRaft mode and a Spark worker; the coordinator
also carries the Spark master, the Doris frontend, RustFS and Gravitino, and the workers the
two Doris backends. Only the services of the architecture under test run during a
measurement, since a 15 GiB node cannot host Doris, Spark and Gravitino at once.

The TPC-DS study ran separately on a single large host, 80 Ampere Neoverse-N1 cores at
3.0 GHz with 256 GiB RAM and a 1 TB SSD on Fedora Linux 41, because the three-node cluster
cannot hold a scale-factor-100 dataset. Its absolute numbers are not comparable to the
cluster figures.

The live deployment today is the six-node **bd** cluster; see `docs/BD_CLUSTER.md` for the
as-built node, role and port inventory.

## Setup

Python 3.12, managed with [uv](https://docs.astral.sh/uv/).

```bash
uv sync          # installs dependencies and the editable stackie package
```

On the bd nodes `uv sync` stalls on the large pyspark wheel and numpy 2.x crashes on those
CPUs, so build a minimal environment instead and take pyspark from `SPARK_HOME`:

```bash
uv venv --python 3.12 .venv
uv pip install h3 confluent-kafka pymysql requests "numpy<2" "pandas<2.2" pyarrow boto3
uv pip install -e . --no-deps
```

## Running

```bash
# Bring up only the architecture under test
bash cluster/bringup.sh start lambda        # Kafka + Doris + Spark
bash cluster/bringup.sh start lakehouse     # Kafka + Gravitino + Spark
bash cluster/bringup.sh status

# Platform benchmark: ingest, footprint and query phases
bash bench/run_platform.sh                              # PHASE=ingest, full matrix
PHASE=footprint SINKS="doris iceberg" bash bench/run_platform.sh
PHASE=query ENGINES=spark bash bench/run_platform.sh

# The grid campaign the thesis reports
bash bench/run_raw_grid_stream.sh

# Load results and draw the figures
uv run python bench/load_platform_results.py
uv run python bench/viz_platform.py

# TPC-DS serving study
uv run python tpcds/prep/gen_doris_schema.py --db tpcds_lz4_1 --codec lz4
uv run python tpcds/prep/load_iceberg.py --sf 100 --codec lz4
uv run python tpcds/viz/viz_olap_sf100.py

# Real-time demo (Kafka -> Spark -> Doris -> Streamlit)
./cluster/live_demo.sh start                # on bd-2
./cluster/live_demo.sh streamlit            # on bd-6, http://10.1.11.10:8501

# Build the thesis PDF (requires xelatex + biber, not pdflatex/bibtex)
cd capstone_thesis && make build
```

## Documentation

- `docs/platform_benchmark_plan.md` is the authoritative benchmark design.
- `docs/BD_CLUSTER.md` documents the live bd cluster; `docs/CLUSTER.md` and `docs/migration/`
  cover the retired three-node deployment the measurements were taken on.
- `CLAUDE.md` records the schemas, conventions and cluster gotchas in detail.
- `capstone_thesis/main.pdf` is the report itself (built from `capstone_thesis/main.tex`).

## License

Academic thesis work.
