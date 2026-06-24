# Tech Stack: Lambda vs Lakehouse

Both architectures share the **ingest + process** stages; they differ in how data is stored, reprocessed, and served.

> **Implementation policy** — write all jobs in **PySpark** and **PyFlink** (Python APIs) and write to every store through its **native connector** (spark-doris-connector, flink-doris-connector, and the Iceberg connectors). **Do not use the raw HTTP Stream Load path.** The lakehouse table format is **Apache Iceberg**; Delta Lake and Hudi were evaluated but dropped (neither commits to RustFS through Flink).

## Shared (ingest + process)

- **Ingest** — Apache Kafka 4.1.2 (3-broker KRaft, topic `ufms.telemetry`, 12 partitions, RF=3, zstd).
- **Process** — PySpark 3.5 Structured Streaming or PyFlink 1.20.1.
- **Producer** — `engines/producer/producer.py` replays the bus-GPS slice into Kafka.

## Lambda Architecture (Doris speed layer + RustFS batch layer)

The same Kafka feed drives a low-latency **speed layer** (stream into Doris) and a reprocessable **batch layer** (raw events landed on RustFS, periodically recomputed), reconciled in a **serving layer** view. Apache Doris is the MPP OLAP serving warehouse; RustFS is the immutable batch master store.

```
Kafka -> Spark / Flink -> Doris                       (speed layer)
Kafka -> raw Parquet on RustFS -> batch job -> Doris  (batch layer)
query -> Doris serving view (speed UNION batch)       (serving layer)
```

- **Speed layer** — PySpark 3.5 Structured Streaming or PyFlink 1.20.1 streams Kafka into **Apache Doris** 4.0.5 (FE `stackie1:9030` (MySQL) / `:8030`, BE on stackie2/3) through each engine's native Doris connector (UNIQUE KEY / Merge-on-Write upsert). Serves recent windows at low latency; overwritable for the range a batch run has not yet recomputed.
  - **Spark** → [spark-doris-connector](https://doris.apache.org/docs/3.x/ecosystem/spark-doris-connector) (`org.apache.doris:spark-doris-connector-spark-3.5:26.0.0`): `df.write.format("doris").option("doris.fenodes","stackie1:8030").option("doris.table.identifier","db.table").option("user",...).option("password",...).mode("append").save()`.
  - **Flink** → [flink-doris-connector](https://doris.apache.org/docs/3.x/ecosystem/flink-doris-connector): Doris sink via Flink DataStream / SQL (`'connector' = 'doris'`, `fenodes`, `table.identifier`).
- **Batch layer** — raw telemetry lands immutably as **Apache Parquet on RustFS** (S3-compatible, `stackie1:9000`, bucket `stackie`, partitioned by `event_date`): the append-only master dataset. A periodic Spark batch job (e.g. daily) reads the full history and recomputes the **batch views**, writing them to Doris via spark-doris-connector. Reprocessable, so it covers backfill, late-data correction, and bug-fix replays.
- **Serving layer** — a Doris SQL view merges the two: batch views for the already-recomputed range (`event_date < cutoff`) UNION the speed view for the newer range (`event_date >= cutoff`), deduped on the window key. Queries hit one logical table.
- **Format** — Doris proprietary columnar for serving; open Parquet for the master dataset.
- **Query** — Doris MPP SQL over the serving view.
- **Traits** — low serving latency plus reprocessable history and backfill; cost is more moving parts (landing sink, batch recompute job, serving merge view) and double storage of the recomputed range.

## Lakehouse Architecture (open table format on object storage)

`Kafka -> Spark / Flink -> open table format on object storage`

- **Streaming engine** — PySpark 3.5 Structured Streaming or PyFlink 1.20.1 writes the table format via its Iceberg sink (iceberg-spark-runtime / iceberg-flink-runtime).
- **Object storage** — RustFS (S3-compatible) at `stackie1:9000`, bucket `stackie`.
- **File format** — Apache Parquet (columnar).
- **Table format** — Apache Iceberg for ACID commits, snapshot isolation, schema/partition evolution.
- **Catalog** — Apache Gravitino (metadata federation).
- **Query** — Spark SQL (or Trino) reading the files in place.
- **Traits** — decoupled storage/compute, cheap object storage, open multi-engine access, schema evolution; higher query latency, larger operational surface (store + table format + catalog + compaction).

## At a Glance

| Dimension          | Lambda (Doris speed + RustFS batch)                    | Lakehouse (Iceberg on RustFS) |
|--------------------|--------------------------------------------------------|------------------------------------------|
| Storage--compute   | speed coupled in Doris; batch on object store          | decoupled (object store + any engine)    |
| On-disk format     | Doris columnar (serve) + Parquet (master)              | open (Parquet + table format)            |
| Query latency      | low (MPP serving view)                                 | higher (object-store reads)              |
| Storage cost       | warehouse + object store (double for recomputed range) | cheap object storage                     |
| Schema evolution   | light schema change (Doris)                            | metadata evolution (snapshot)            |
| Multi-engine read  | serve via warehouse; lake holds raw only               | native (Spark, Trino, ...)               |
| Ops surface        | warehouse + landing + batch job + merge view           | store + table format + catalog + compaction |
