# StackiePlatform — Real-Time Top-K Busy-Cell Detection over HCMC Bus GPS

Bachelor/Specialized-Project thesis (DATN) and its benchmark platform.

**Real-Time Top-K Busy-Route Detection for the Ho Chi Minh City Bus Network: A
Streaming Benchmark of Sketch Algorithms across PySpark, PyFlink, and a Python
Baseline.**
Author: Phan Quốc Khải (2252339), HCMUT.

## What this is

A bus dispatcher needs to know, in near real time, which geographic regions are
carrying the most vehicle/passenger load — the **top-K busiest H3 cells right
now**. Answering this exactly over a sliding window costs memory linear in the
number of distinct cells. Sketch-based heavy-hitter algorithms trade a little
accuracy for sub-linear memory.

This project benchmarks four sketches — **Space-Saving, Misra-Gries, Count-Min
Sketch, Lossy Counting** (plus an exact oracle) — for approximate top-K cell
detection, deployed across three streaming engines:

- **PySpark Structured Streaming**
- **Flink** (native-JVM DataStream; PyFlink could not sustain the fan-out)
- a **Python + confluent-kafka** single-process baseline

The workload is a real production dataset: **1.002 billion GPS events** from
**3,077 vehicles** collected Jan–Jun 2025 by the UFMS telematics system. The
headline experiments use a reproducible 50-vehicle, 7-day slice (1,095,348
events) over H3 resolution-8 cells with 5-minute sliding windows (10-second
slide).

## Headline result

On the medium slice (60,450 sliding windows), **Spark Structured Streaming with
Space-Saving at ε = 0.005** gives the best accuracy (Precision@10 = 0.856,
ARE = 0.103), beating the Python baseline (P@10 = 0.458) by ~87%. Count-Min
Sketch consistently underperforms because hash-collision bias inflates the
top-K ranking. Recommended deployment: **Spark + Space-Saving, ε = 0.005,
K = 10**.

The thesis also includes a Kafka/Doris infrastructure benchmark, an operational
cost model (AWS/GCP pricing), an OLAP serving-layer comparison (Doris /
ClickHouse / Iceberg-Spark), and a bus-domain analysis (busiest routes, stop
detection, hot-cell heatmaps).

## Pipeline

```
UFMS GPS  →  Kafka (ufms.telemetry)  →  Spark / Flink / Python  →  Doris
            (3-broker KRaft)            (sketch top-K per window)   (sink + OLAP)
                                                                       │
                                              Grafana + Streamlit live dashboards
```

## Repository layout

```
src/stackie/   installable package: common config, utils, sketches, ufms_pb2
engines/       spark/ flink/ dask/ python/ producer/ oracle/  (the streaming jobs)
bench/         benchmark harness (run.sh, oracle, metrics, extract_*, viz_*)
cost/          operational cost model + figures
dashboard/     Streamlit live dashboard (pydeck H3 hexagons)
cluster/       ops + incident-response scripts, Grafana dashboards, chrony
thesis_report/ LaTeX thesis (build with pdflatex; thesis.pdf is the deliverable)
docs/          design docs (4_angles.md is the authoritative spec)
ingest/        S3/parquet/protobuf ingestion scripts
notebooks/     exploratory notebooks
archive/       superseded one-off scripts
graphify-out/  generated knowledge graph (graph.html, GRAPH_REPORT.md)
```

`docs/4_angles.md` is the authoritative benchmark design. `CLAUDE.md` documents
the cluster topology, schemas, and conventions in detail.

## Setup

Python 3.12, managed with [uv](https://docs.astral.sh/uv/).

```bash
uv sync          # installs deps + the editable `stackie` package
```

The 3-node cluster (Kafka 4.1, Doris 4.0, Spark 3.5, Flink 1.20, RustFS S3) is
assumed already running. Hostnames and credentials are checked in by design —
this is a private thesis cluster.

## Running

```bash
# Build the exact-oracle ground truth, then the benchmark sweeps
uv run python bench/oracle_build.py --slice medium
bash bench/run.sh                       # OFAT sweeps S1–S7, 5 reps each

# Stream a slice into Kafka
uv run python engines/producer/producer.py --csv-dir data/medium --rate-rps 3000

# A streaming engine job
spark-submit --master spark://stackie1:7077 engines/spark/topk.py \
    --algo ss --epsilon 0.005 --k 10 --run-id demo

# Real-time demo (Kafka → Spark → Doris → Streamlit)
./cluster/live_demo.sh start            # on bd-2
./cluster/live_demo.sh streamlit        # on bd-6 -> http://10.1.11.10:8501

# Build the thesis PDF
cd thesis_report && pdflatex thesis && bibtex thesis && pdflatex thesis && pdflatex thesis
```

## Data slices

| Slice  | Filter                              | Rows        |
|--------|-------------------------------------|-------------|
| small  | `2025-06-20`, 5 vehicles            | ~86 K       |
| medium | `2025-06-16..22`, 50 vehicles       | 1,095,348   |
| large  | `2025-06-01..30`                    | ~30 M+      |

## License

Academic thesis work. See `thesis_report/LICENSE.txt` for the thesis-template
license.
