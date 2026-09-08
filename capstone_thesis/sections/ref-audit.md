# Bibliography verification record

Every entry in `sections/ref.bib` was checked against the published record on
**2026-09-02**, using DBLP and publisher metadata, and for two entries the paper's
own title page. This file records what was found. Keep it in step when adding or
changing an entry.

It is a working document, not part of the LaTeX build.

---

## 1. Substantive errors found and corrected

These five would have survived into the defence. The first is the serious one.

### 1.1 `LopezEtAl2016` — entry described no real paper

| | Recorded before | Actual |
|---|---|---|
| Authors | Juan Soto, Martin Hirzel, Burak Emir | Martin Andreoni Lopez, Antonio Gonzalez Pastana Lobato, Otto Carlos M. B. Duarte |
| Title | Performance Evaluation of Open Source Data Stream Processing Systems | A Performance Comparison of Open-Source Stream Processing Platforms |
| Venue | DEBS 2016, pp. 263–266 | IEEE GLOBECOM 2016, pp. 1–6 |
| DOI | — | 10.1109/GLOCOM.2016.7841533 |

The author list, title, and venue did not belong to any single publication. The
citation key names Lopez, so the entry was corrected to the Lopez, Lobato, and Duarte
paper the key refers to.

**The prose was wrong too, and independently.** The old Chapter 3 sentence read:

> Lopez et al. compared open-source systems on a DEBS grand challenge dataset,
> identifying serialization overhead and state backend choice as dominant performance
> factors.

The real paper compares Storm, Flink, and Spark Streaming on a network traffic anomaly
detection workload, and reports that the native stream processors sustained higher
throughput while Spark Streaming recovered from node failure more gracefully. The
sentence was rewritten in `related-works.tex` to match.

### 1.2 `Asyabi2022Gadget` — wrong venue

Recorded as DEBS 2022. The paper appeared at **EuroSys 2022**, pp. 559–574,
DOI 10.1145/3492321.3519592. Pages were already correct.

### 1.3 `Henning2024ShuffleBench` — wrong title

Recorded as "... with Distributed **Streaming** Frameworks". The published title is
"... with Distributed **Stream Processing** Frameworks". ICPE 2024, pp. 2–13,
DOI 10.1145/3629526.3645036 were correct.

### 1.4 `SparkStreaming` — dead URL

The recorded `docs/3.5.0/structured-streaming-programming-guide.html` returns **HTTP 404**;
Spark removed that patch version's docs. Repointed to the **3.5.8** guide, which is also
the Spark version this thesis deploys.

### 1.5 `KarimovEtAl2018` — prose mis-described the paper

The entry itself was correct, but the Chapter 3 sentence claimed the study evaluated
"Flink, Spark Structured Streaming, and **Beam** on a **retail order processing**
workload". The paper benchmarks **Storm, Spark, and Flink** on workloads "based on
real-life, industrial use-cases inspired by the **online gaming** industry", with an
emphasis on windowed operations. Beam is not among the systems tested. Corrected.

---

## 2. Metadata completed

Verified correct in substance, but incomplete or slightly off. All corrected.

| Key | Field | Was | Now |
|---|---|---|---|
| `Kallas2020DiffStream` | pages | 1–29 | 153:1–153:29 (article 153) |
| `Raasveldt2018Fair` | pages | 1–6 | 2:1–2:6 (article 2) |
| `Hesse2021ESPBench` | pages | absent | 201–212 |
| `HenningHasselbring2024Scalability` | pages | absent | 111879 (article number) |
| `YueRabl2024Survey` | pages | absent | 24–43 |
| `Bordin2020DSPBench` | author | Luiz Gustavo Fernandes | Luiz Gustavo Leão Fernandes |

DOIs were added to every entry that has one (17 entries had none). `urldate` was added
to all `@misc` web resources. Every URL in the file was confirmed to resolve.

---

## 3. Checked and found correct

No change needed: `ChintapalliEtAl2016`, `StonebrakerEtAl2005`, `AkidauEtAl2015`,
`Pagliari2020NAMB`, `Wu2019TRAK`, `VanDongen2020`, `FuSoman2021Uber`, `JainEtAl2023`,
`NambiarPoess2006`, `Ifath2025streamline`, `Armbrust2021Lakehouse`.

**One point worth recording**, because a checker may raise it: DBLP lists the CIDR 2021
Lakehouse paper with Zaharia first, whereas `ref.bib` has Armbrust first. The paper's own
title page reads "Michael Armbrust, Ali Ghodsi, Reynold Xin, Matei Zaharia". The bib
follows the paper. This is DBLP's ordering convention, not an error in the entry.

---

## 4. Entries added

Added to close the topic gaps in Chapter 3. All verified the same way.

**Streaming engines and benchmarks:** `ArasuEtAl2004` (Linear Road, VLDB 2004),
`ShuklaEtAl2017` (RIoTBench).

**Streaming foundations:** `ArmbrustEtAl2018StructuredStreaming` (SIGMOD 2018),
`KrepsEtAl2011Kafka` (NetDB 2011), `Kreps2014Kappa`, `MarzWarren2015`.

**Lakehouse and table formats:** `ArmbrustEtAl2020DeltaLake` (PVLDB 2020),
`CamachoRodriguez2024LSTBench` (SIGMOD 2024), `HarbyZulkernine2025LakehouseSurvey`
(Information Systems 2025), `ApacheIceberg`.

**Real-time OLAP warehouses:** `YangEtAl2014Druid` (SIGMOD 2014), `ImEtAl2018Pinot`
(SIGMOD 2018), `SchulzeEtAl2024ClickHouse` (PVLDB 2024), `ClickBench`.

**Text-to-SQL:** `YuEtAl2018Spider` (EMNLP 2018), `LiEtAl2023BIRD` (NeurIPS 2023),
`PourrezaRafiei2023DINSQL` (NeurIPS 2023), `GaoEtAl2024DAILSQL` (PVLDB 2024),
`HongEtAl2025TextToSQLSurvey` (TKDE 2025).

**Transit and modelling:** `GTFSReference`, `NewsonKrumm2009` (ACM SIGSPATIAL 2009),
`KimballRoss2013`.

**One entry removed:** `DatabricksTPCDSKit` was present but never cited, and Chapter 4
states explicitly that it loads the pre-generated SF=100 snapshot published with
TPCDS\_PySpark rather than regenerating the data. It described tooling the thesis does not
use, so it was dropped.

**A gap in the available evidence, recorded deliberately:** Apache Doris has no published
academic paper, so `ApacheDoris` cites its documentation. Chapter 3 states this explicitly
rather than leaving the asymmetry silent, since Druid, Pinot, and ClickHouse each have a
peer-reviewed account and Doris, the system this thesis actually deploys, does not.

---

## 5. How to re-run this check

DBLP's search API returns structured metadata and is the fastest way to verify a batch.
It rate-limits, so space the requests:

```bash
curl -s "https://dblp.org/search/publ/api?q=<title+words>&format=json&h=5"
```

For a disputed author list, prefer the paper's own title page over any index.
