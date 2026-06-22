# Related Work: Streaming Data-Platform Benchmarks

How this thesis positions against the published benchmarking literature, and the metrics + datasets
each prior work uses.

## What this thesis does (the positioning)

This thesis benchmarks a **full streaming data platform end-to-end** (ingest -> storage -> serve) and
compares **two architectures** on one workload:

- **Two-tier OLAP warehouse**: Kafka -> Spark / Flink -> **Doris**
- **Lakehouse**: Spark / Flink -> **Iceberg / Delta / Hudi** (Parquet on object store, Gravitino catalog)

The workload is a **real urban-mobility GPS stream** (HCMC bus telemetry, windowed H3-cell aggregation).
Metrics span **ingest throughput + freshness, query latency, storage + cost, fault recovery, and schema
evolution**.

No single published benchmark does all of this. The related literature falls into **three lineages**, each
covering only part of the scope. That missing intersection is the contribution. The three lineages:

- **A. Stream-processing engine benchmarks** -- the ingest/compute tier (throughput + latency), engine vs engine.
- **B. Lakehouse / open-table-format benchmarks** -- the storage tier (load, query, storage, stability).
- **C. Architecture patterns + serving/warehouse standards** -- frame the warehouse-vs-lakehouse split and the serving tier.

---

## Lineage A -- Stream-processing engine benchmarks

Cover the ingest/compute tier. Dominant metrics: throughput and latency. Almost all are engine-vs-engine
with no storage-format or serving axis.

| Paper | Venue / Yr | Systems tested | Dataset | Metrics |
|---|---|---|---|---|
| **Linear Road** (Arasu, Cherniack, et al.) | VLDB 2004 | Aurora, STREAM vs an RDBMS | Synthetic **expressway tolling** sim (variable tolls, accidents, congestion) | Response time per query type; max supported expressways ("L-rating") |
| **Yahoo Streaming Benchmark** (Chintapalli et al.) | IPDPSW 2016 | Storm, Spark Streaming, Flink | Synthetic **ad-click** events over Kafka | Throughput, 99th-pct event-time latency |
| **Benchmarking Distributed Stream Data Processing Systems** (Karimov et al.) | ICDE 2018 | Storm, Spark, Flink | Synthetic **online-gaming** use cases | **Sustainable throughput**, event-time latency (SUT/driver separation) |
| **OSPBench** (van Dongen & Van den Poel) | IEEE TPDS 2020 | Spark Streaming, **Structured Streaming, Flink**, Kafka Streams | **Real Dutch (NDW) highway traffic-sensor** feed | Latency, throughput, scalability, **fault recovery**, resource use |
| **Theodolite** (Henning & Hasselbring) | Big Data Research 2021 | Flink, Kafka Streams (+ Beam runners) | Industrial-IoT power-monitoring sensor | **Scalability** (resource demand vs load) |
| **RIoTBench** (Shukla et al.) | CCPE 2017 | Storm (Azure) | Real **smart-city / fitness IoT** streams (500-10k msg/s) | Throughput, latency, jitter; 27 micro-tasks, 4 apps |
| **ESPBench** (Hesse et al.) | ICPE 2021 | Spark, Flink, Hazelcast Jet (via Beam) | Enterprise / manufacturing sensor | Latency, correctness |
| **ShuffleBench** | arXiv 2024 | Flink, Spark, Kafka Streams, Hazelcast | Shuffle-heavy synthetic | Throughput, latency |
| **Fault-recovery benchmarking** (arXiv 2404.06203) | 2024 | Flink, Spark, Kafka Streams | Streaming generators | **Recovery time, throughput dip after failure** |
| **Nexmark** (NEXMark / Apache Beam impl) | 2002 spec; Beam impl | Flink, Beam runners | Synthetic **online-auction** events (Person/Auction/Bid) | Throughput, **cores** (CPU per unit throughput); 13 SQL queries |
| **A Survey of Stream Processing System Benchmarks** | Springer 2024 | -- (survey) | -- | Taxonomy / anchor for the section |

**Per-paper notes**

- **Linear Road** -- the ancestor of streaming benchmarks and the closest *domain* match here: it models a
  metropolitan expressway with vehicles emitting position reports, computing tolls, congestion, and accident
  alerts. Same shape as bus-GPS telemetry, but fully synthetic and over a stream-DB, not a modern engine/storage stack.
- **Yahoo Streaming Benchmark** -- the canonical industrial streaming benchmark; an ad-campaign click count
  over Kafka. Established throughput + 99th-pct latency as the default reporting pair. Already cited in `thesis.bib`.
- **Karimov et al.** -- the methodological reference: defines **sustainable throughput** and rigorous
  event-time latency, and insists on separating the system-under-test from the load driver. This thesis follows
  the same SUT/driver discipline. Already cited in `thesis.bib`.
- **OSPBench (van Dongen 2020)** -- the **closest method match**. Benchmarks Spark Structured Streaming, Flink,
  and Kafka Streams on a *real* Dutch highway traffic-sensor feed; reports latency, throughput, scalability, and
  fault recovery. Engine-only: no storage-format axis and no warehouse-vs-lakehouse comparison, which is exactly
  the gap this thesis fills on the storage side.
- **Theodolite** -- contributes the *scalability* metric (resource demand as a function of load), on IIoT sensor
  workloads. Complements the fixed-load throughput/latency view.
- **RIoTBench** -- a 27-task smart-city IoT suite on real sensor streams; relevant for the IoT-telemetry domain
  but single-engine (Storm) and no storage layer.
- **ESPBench** -- enterprise/manufacturing sensor workload run portably across Spark/Flink/Jet via Beam; adds
  a correctness check alongside latency.
- **ShuffleBench** -- isolates large-scale shuffle/state, the part of the workload that stresses windowed
  aggregation; useful as a stressor analog for the H3-cell aggregation here.
- **Fault-recovery benchmarking (2024)** -- directly maps to this thesis's fault-recovery axis: measures
  recovery time and the post-failure throughput dip across Flink/Spark/Kafka Streams.
- **Nexmark** -- streaming-SQL over auction events; notable for reporting **cost as cores** (CPU per unit
  throughput), an efficiency framing this thesis echoes in its storage+cost axis.
- **Survey (2024)** -- anchors the taxonomy and confirms the field is overwhelmingly engine-centric.

---

## Lineage B -- Lakehouse / open-table-format benchmarks

Cover the storage tier. Dominant metrics: data-load time, query latency, storage footprint, and stability.
None include a streaming-ingest axis or a head-to-head against a real OLAP warehouse.

| Paper | Venue / Yr | Systems tested | Dataset | Metrics |
|---|---|---|---|---|
| **Analyzing & Comparing Lakehouse Storage Systems (LHBench)** (Jain et al.) | CIDR 2023 | **Delta, Hudi, Iceberg** (Spark on EMR/S3) | **TPC-DS** | Data-load time, query latency, metadata/upsert cost (Delta ~1.4x Hudi, ~1.7x Iceberg on query; Hudi ~10x slower load) |
| **LST-Bench** (Microsoft) | SIGMOD 2024 | Delta, Iceberg, Hudi (Spark, Trino, Databricks, Fabric, Snowflake) | TPC-DS-derived | Performance, efficiency, **stability / longevity** (degradation over time) |
| **Lakehouse: A New Generation of Open Platforms...** (Zaharia, Ghodsi, Xin, Armbrust) | CIDR 2021 | -- (vision) | -- | Defines the lakehouse architecture this thesis instantiates |
| **Delta Lake** (Armbrust et al.) | VLDB 2020 | Delta Lake | -- | ACID table-storage internals over cloud object stores |
| **Data Lakehouse: a survey & experimental study** | Information Systems 2024 | survey + experiments | -- | Recent survey anchor |

**Per-paper notes**

- **LHBench (Jain 2023)** -- the most direct prior comparison of the three open table formats. Loads and queries
  TPC-DS on Spark/S3 and shows Hudi's keyed-upsert design pays a heavy bulk-load tax. This thesis reuses the same
  Delta/Iceberg/Hudi axis but drives it from a *streaming* ingest path and pits it against Doris.
- **LST-Bench (2024)** -- adds the **stability/longevity** dimension (how performance degrades as a table
  accumulates commits), which is exactly the kind of write-amplification concern relevant to continuous streaming
  ingest. Multi-engine.
- **Lakehouse CIDR 2021** -- the vision paper defining "lakehouse"; the conceptual basis for the thesis's
  lakehouse arm. Not itself a benchmark.
- **Delta Lake VLDB 2020** -- the storage-internals reference for one of the three formats under test.
- **Data Lakehouse survey (IS 2024)** -- recent survey/experimental study; useful framing for the storage tier.

---

## Lineage C -- Architecture patterns + serving / warehouse standards

Frame the two-tier-vs-lakehouse split and the serving (query) tier.

- **Lambda architecture** (Marz & Warren, *Big Data*, 2015) vs **Kappa** (Kreps, "Questioning the Lambda
  Architecture", 2014) -- the architectural debate this thesis instantiates. The two-tier warehouse arm is a
  Lambda-style speed+batch design (Kafka -> engine -> Doris with batch recompute); Kreps argues a single
  replayable-log streaming layer suffices. The thesis supplies measured evidence for the trade-off.
- **TPC-DS / TPC-H** -- the query-side standard. TPC-DS is already used in this thesis for the
  warehouse-vs-lakehouse query comparison; it is also the dataset LHBench and LST-Bench run on.
- **ClickBench / Star Schema Benchmark (SSB)** -- real-time OLAP serving benchmarks (ClickHouse, Doris,
  StarRocks). ClickBench is a single-table denormalized web-analytics dataset (~99.9M rows, 105 cols) reporting
  median query latency. These frame the Doris serving tier of the two-tier arm.

---

## Master matrix: who measures what, on which data

Rows = prior work; columns = the metric axes this thesis spans. `Y` = reported; blank = not addressed.
"Data" = synthetic generator (S) vs real-world feed (R).

| Work | Data | Throughput | Latency | Scalability | Fault recovery | Storage/cost | Query latency | Schema evol. |
|---|:--:|:--:|:--:|:--:|:--:|:--:|:--:|:--:|
| Linear Road 2004 | S | Y | Y | | | | Y | |
| Yahoo SB 2016 | S | Y | Y | | | | | |
| Karimov 2018 | S | Y | Y | Y | | | | |
| **OSPBench 2020** | **R** | Y | Y | Y | Y | | | |
| Theodolite 2021 | R | Y | Y | Y | | | | |
| RIoTBench 2017 | R | Y | Y | | | | | |
| ESPBench 2021 | S/R | Y | Y | | | | | |
| ShuffleBench 2024 | S | Y | Y | | | | | |
| Fault-recovery 2024 | S | Y | Y | | Y | | | |
| Nexmark | S | Y | Y | | | Y | Y | |
| LHBench 2023 | S (TPC-DS) | | | | | Y | Y | Y |
| LST-Bench 2024 | S (TPC-DS) | | | | | Y | Y | Y |
| ClickBench | S | | | | | | Y | |
| **This thesis** | **R (bus GPS)** | **Y** | **Y** | **Y** | **Y** | **Y** | **Y** | **Y** |

---

## Where this thesis sits (the gap)

- **Datasets.** The field is dominated either by *synthetic* generators (Linear Road, Yahoo, Nexmark, TPC-DS,
  ClickBench) or by real *highway / IoT-sensor* feeds (NDW in OSPBench, RIoTBench's smart-city streams,
  Theodolite's power monitoring). This thesis uses a **real urban-mobility bus-GPS** stream -- real-world like
  OSPBench, but a distinct mobility domain and a different platform question.
- **Metrics.** Everyone reports throughput + latency (p50/p95/p99, event vs processing time). The lakehouse
  lineage adds load/query/storage/stability; Theodolite adds scalability; OSPBench and the 2024 fault paper add
  fault recovery; Nexmark adds cost-as-cores. This thesis reports the **union**: freshness + query latency +
  storage/cost + resilience + schema evolution on one workload.
- **The gap.** Lineage A benchmarks *engines* but ignores the storage-format and serving layer. Lineage B
  benchmarks *table formats* but ignores streaming ingest and never compares against a real OLAP warehouse.
  **No published work benchmarks the full ingest -> store -> serve platform across both a two-tier OLAP
  warehouse (Doris) and a lakehouse (Iceberg/Delta/Hudi) on one real GPS stream.** The closest analogs are
  OSPBench (real traffic data, but engine-only) and LHBench / LST-Bench (formats-only, no streaming, no
  warehouse). The thesis lives at their intersection.

---

## BibTeX

**Already present in `thesis_report/refs/thesis.bib` -- reuse these keys, do not duplicate:**

| Paper | Existing key |
|---|---|
| Yahoo Streaming Benchmark (IPDPSW 2016) | `ChintapalliEtAl2016` |
| Karimov, Benchmarking Distributed Stream Data Processing (ICDE 2018) | `KarimovEtAl2018` |
| Soto/Hirzel/Emir, open-source stream-engine eval (DEBS 2016) | `LopezEtAl2016` |
| OSPBench / van Dongen, Evaluation of Stream Processing Frameworks (TPDS 2020) | `VanDongen2020` |
| ShuffleBench (ICPE 2024) | `Henning2024ShuffleBench` |
| ESPBench (ICPE 2021) | `Hesse2021ESPBench` |
| Henning & Hasselbring, scalability benchmarking (JSS 2024; Theodolite line) | `HenningHasselbring2024Scalability` |
| Vogel, fault-recovery benchmarking (arXiv 2024) | `Vogel2024FaultRecovery` |
| Yue/Boissier/Rabl, Survey of Stream Processing Benchmarks (TPCTC 2024) | `YueRabl2024Survey` |
| Bordin, DSPBench (IEEE Access 2020) | `Bordin2020DSPBench` |
| Armbrust, Lakehouse (CIDR 2021) | `Armbrust2021Lakehouse` |
| Stonebraker, 8 Requirements of Real-Time Stream Processing (2005) | `StonebrakerEtAl2005` |
| Kafka / Doris / Flink / Spark Streaming docs | `ApacheKafka` / `ApacheDoris` / `ApacheFlink` / `SparkStreaming` |

**New entries added to `thesis.bib` by this survey (below):** `ArasuEtAl2004`, `ShuklaEtAl2017`,
`TuckerEtAl2008`, `JainEtAl2023`, `LSTBench2024`, `ArmbrustEtAl2020`, `Kreps2014`, `MarzWarren2015`,
`TPCDS`, `ClickBench`.

```bibtex
@inproceedings{ArasuEtAl2004,
  author    = {Arasu, Arvind and Cherniack, Mitch and Galvez, Eduardo and Maier, David and Maskey, Anurag S. and Ryvkina, Esther and Stonebraker, Michael and Tibbetts, Richard},
  title     = {Linear Road: A Stream Data Management Benchmark},
  booktitle = {Proceedings of the 30th International Conference on Very Large Data Bases (VLDB)},
  pages     = {480--491},
  year      = {2004}
}

@article{ShuklaEtAl2017,
  author  = {Shukla, Anshu and Chaturvedi, Shilpa and Simmhan, Yogesh},
  title   = {{RIoTBench}: An IoT Benchmark for Distributed Stream Processing Systems},
  journal = {Concurrency and Computation: Practice and Experience},
  volume  = {29},
  number  = {21},
  pages   = {e4257},
  year    = {2017},
  doi     = {10.1002/cpe.4257}
}

@inproceedings{TuckerEtAl2008,
  author    = {Tucker, Pete and Tufte, Kristin and Papadimos, Vassilis and Maier, David},
  title     = {{NEXMark} -- A Benchmark for Queries over Data Streams},
  year      = {2008},
  note      = {Apache Beam Nexmark implementation: https://beam.apache.org/documentation/sdks/java/testing/nexmark/}
}

@inproceedings{JainEtAl2023,
  author    = {Jain, Paras and Kraft, Peter and Power, Conor and Das, Tathagata and Stoica, Ion and Zaharia, Matei},
  title     = {Analyzing and Comparing Lakehouse Storage Systems},
  booktitle = {Conference on Innovative Data Systems Research (CIDR)},
  year      = {2023}
}

@article{LSTBench2024,
  author  = {Camacho-Rodr{\'i}guez, Jes{\'u}s and Agrawal, Ashvin and Gruenheid, Anja and Gosalia, Ashit and Petculescu, Cristian and Aguilar-Saborit, Josep and Floratou, Avrilia and Curino, Carlo and Ramakrishnan, Raghu},
  title   = {{LST-Bench}: Benchmarking Log-Structured Tables in the Cloud},
  journal = {Proceedings of the ACM on Management of Data (PACMMOD/SIGMOD)},
  volume  = {2},
  number  = {1},
  year    = {2024},
  doi     = {10.1145/3639314}
}

@article{ArmbrustEtAl2020,
  author  = {Armbrust, Michael and Das, Tathagata and Sun, Liwen and Yavuz, Burak and Zhu, Shixiong and Murthy, Mukul and Torres, Joseph and van Hovell, Herman and Ionescu, Adrian and {\L}uszczak, Alicja and {\'S}witakowski, Micha{\l} and Szafra{\'n}ski, Micha{\l} and Li, Xiao and Ueshin, Takuya and Mokhtar, Mostafa and Boncz, Peter and Ghodsi, Ali and Paranjpye, Sameer and Senster, Pieter and Xin, Reynold and Zaharia, Matei},
  title   = {Delta Lake: High-Performance ACID Table Storage over Cloud Object Stores},
  journal = {Proceedings of the VLDB Endowment},
  volume  = {13},
  number  = {12},
  pages   = {3411--3424},
  year    = {2020},
  doi     = {10.14778/3415478.3415560}
}

@misc{Kreps2014,
  author       = {Kreps, Jay},
  title        = {Questioning the Lambda Architecture},
  howpublished = {O'Reilly Radar},
  year         = {2014},
  url          = {https://www.oreilly.com/radar/questioning-the-lambda-architecture/}
}

@book{MarzWarren2015,
  author    = {Marz, Nathan and Warren, James},
  title     = {Big Data: Principles and Best Practices of Scalable Real-Time Data Systems},
  publisher = {Manning Publications},
  year      = {2015}
}

@misc{TPCDS,
  author       = {{Transaction Processing Performance Council}},
  title        = {{TPC-DS}: Decision Support Benchmark},
  howpublished = {\url{https://www.tpc.org/tpcds/}},
  year         = {2021}
}

@misc{ClickBench,
  author       = {{ClickHouse, Inc.}},
  title        = {{ClickBench}: A Benchmark for Analytical Databases},
  howpublished = {\url{https://benchmark.clickhouse.com/}},
  year         = {2022}
}
```
