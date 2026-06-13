# THESIS MASTER PLAN — Streaming GPS Anomaly Detection + Top-K Heavy Hitters on UFMS

**Owner**: phankhai5004@gmail.com
**Start date**: 2026-05-28
**Target defense**: TBD (fill in)
**Cluster**: stackie1, stackie2, stackie3 (3-node, 16 vCPU/32 GB each)
**Status**: design + partial implementation done; gaps remain in real-data benchmarks, statistical rigor, related work, LaTeX scaffold.

This file is the **single source of truth** for all future Claude sessions. Read this first. Read `checkpoints/INDEX.md` second. Then act.

---

## 0. How to use this file (rules for future sessions)

1. **Before any work**: read this file end-to-end, then read latest 3 entries in `checkpoints/INDEX.md`.
2. **After any work**: write a new checkpoint to `checkpoints/SESSION_<YYYY-MM-DD>_<short-topic>.md` using `checkpoints/_TEMPLATE.md`. Append one line to `checkpoints/INDEX.md`.
3. **Never delete** prior checkpoints. Mark superseded ones in INDEX with `[SUPERSEDED by ...]`.
4. **One phase at a time**. Don't skip ahead. The phases below are ordered.
5. **Cluster mutations** (Kafka topic recreation, Doris DDL, dropping data): require user confirmation in chat. Document the command, do NOT auto-run.
6. **Caveman mode**: keep prose terse in checkpoints. LaTeX is normal English.

---

## 1. Thesis topic + framing

**Final title** (locked 2026-05-29): *Real-Time Top-K Busy-Route Detection for the Ho Chi Minh City Bus Network: A Streaming Benchmark of Sketch Algorithms across PySpark, PyFlink, and a Python Baseline*

Replace `\title{...}` in `thesis_report/thesis.tex` with this when Phase 6 begins.

**Type**: HCMUT Specialized Project (per `\reporttype{Specialized Project}` in `thesis.tex`).
**Author**: Phan Quốc Khải (2252339) — **solo write** (confirmed 2026-05-29). Remove Quân from `\stuname{...}` in `thesis.tex` when Phase 6 begins.
**Supervisors**: Assoc. Prof. Thoại Nam, PhD. Diệp Thanh Đăng.

**Scope of this thesis** (per user 2026-05-29 instruction): the existing prose in `thesis_report/chapters/main/*.tex` (Stackie / Iceberg / MinIO / Gravitino / Druid / Kyuubi) is **template scaffolding only — to be discarded**. We write fresh content matching the real codebase: streaming top-K busy-route detection + 4-angle anomaly benchmark on Doris + Kafka + Spark + Flink.

**Anchor question**: For HCMC bus dispatcher needing "10 busiest h3 cells right now" at p95 < 2 s end-to-end at 3000 vehicles × 1 Hz, which (engine, algorithm, ε, K) is optimal in accuracy, memory, and cost?

**Why defensible**: (a) classic heavy-hitter algorithms with provable bounds (Space-Saving, Misra-Gries, Count-Min, Lossy Counting), (b) industry-standard engine comparison (PySpark vs PyFlink vs Python+confluent-kafka), (c) real 1B-row UFMS workload, (d) actual cluster benchmarks with statistical rigor (5 reps, 95% CI).

---

## 2. Status audit (what exists already)

### 2.1 Built and working

| Asset | Path | Notes |
|---|---|---|
| Cluster | stackie1/2/3 | Kafka 4.1.2 KRaft, Doris 4.0.5, Spark 3.5.x, Flink 1.20.1, RustFS S3 |
| LaTeX template | `thesis_report/` | HCMUT thesis class, 7 main chapters; intro/background/related-works already ~80% written |
| Raw data | Doris `stackie.gps_raw` | ~1B rows, Jan–Jun 2025, 3077 vehicles |
| Sink tables (UFMS) | `ufms.anomalies`, `features`, `eta_pred`, `driver_score`, `anomalies_gt`, `topk_cells`, `bench_results`, ... | DDL applied 2026-05-15 |
| Sketches | `sketches/{space_saving,misra_gries,count_min,lossy_counting,exact}.py` + factory | Pure Python, used across engines |
| Producer | `producer/producer.py` | Doris → Kafka, JSON, rate-controlled, lateness injection ready |
| Spark job | `jobs/spark/topk.py` | `foreachBatch` + driver-side sketch state |
| Flink job | `jobs/flink/topk.py` | `KeyedProcessFunction` + ValueState + RocksDB |
| Python baseline | `python_baseline/topk.py` | confluent-kafka consumer + Doris Stream Load |
| Bench harness | `bench/run.sh`, `bench/aggregate.py`, `bench/accuracy.sql` | Run orchestration + accuracy join |
| Kafka+Spark bench | `bm_kafka_spark/{bench_kafka,bench_spark,viz_results}.py` | Already produced 8 figures |
| Visualization demo | `sketches_demo.py` + `sketches_demo.png` | Synthetic 1.78M-event run, all 5 algos |
| Design docs | `4_angles.md`, `idea6_topk_routes.md`, `THESIS_SUMMARY.md`, `thesis_figures_plan.md` | Authoritative specs |
| Result archive | `results/spark/`, `results/kafka/`, `results/idea6/`, `results/figures/` | Many runs already captured |

### 2.2 Confirmed cluster numbers (do NOT re-measure unless engine version changes)

- Kafka peak: **115k msg/s** synthetic 300 B payload, acks=1, zstd, 3 brokers
- Spark workers: 3 × 7 cores = **21 cores** total
- Kafka topic: `ufms.telemetry` — 12 partitions, replication 3
- Doris FE: stackie1:9030 (MySQL), 8030 (HTTP Stream Load)
- Daily volume: ~9.2 M GPS points, ~2350 vehicles active
- Quirks: `x = lon`, `y = lat`, `datetime = epoch seconds`

### 2.3 What is NOT yet done

1. **Real-data top-K runs at all three engines with all algorithms × ε sweep × multiple slices** (only one algo at ε=0.01 captured in `results/idea6/`).
2. **Oracle ground truth top-K computed from Doris** (`ufms.topk_oracle`) for the medium slice — needed for P@K, ARE, τ.
3. **Statistical rigor**: 5 runs per cell, mean ± stdev, 95% CI. Current runs are single-shot.
4. **Failure recovery test**: kill one TaskManager / executor mid-run, measure lag-to-zero recovery. Required by `idea6_topk_routes.md` §17.
5. **Mergeability test**: simulate two partitioned producers, prove sketches merge losslessly. Currently no code.
6. **Skew adversarial workload**: synthetic where 1 cell = 99% of mass — measure sketch degradation.
7. **Related work / lit review** in any artifact.
8. **LaTeX scaffold** — no `thesis/` directory, no `.tex` files, no bib.
9. **Defense narrative draft** — bullet exists in `4_angles.md` §End, not prose.

---

## 3. Suitability assessment (vs published thesis / paper standards)

### 3.1 Algorithm choice — **OK for thesis**

| Algorithm | Canonical citation | Suitable? |
|---|---|---|
| Space-Saving | Metwally, Agrawal, El Abbadi 2005 (ICDT) | ✅ standard |
| Misra-Gries | Misra & Gries 1982 (Sci. Comp. Prog.) | ✅ classical baseline |
| Count-Min Sketch | Cormode & Muthukrishnan 2005 (J. Algorithms) | ✅ standard |
| Lossy Counting | Manku & Motwani 2002 (VLDB) | ✅ classical baseline |
| Exact (oracle) | trivial | ✅ ground truth |

These four sketches are the *de facto* heavy-hitter algorithm comparison set. Any thesis on streaming top-K cites them. Coverage is complete; do not add more (`Sticky Sampling`, `CountMin-CU`, etc. would be incremental for a Master's; out of scope for undergrad).

**Recommended addition (optional)**: discuss but do NOT implement ECM-sketch / WCSS for sliding-window variants. Cite as future work.

### 3.2 Engine choice — **OK for thesis**

Spark Structured Streaming vs Flink DataStream vs hand-rolled Python is the standard comparison set in published streaming benchmarks:

- Chintapalli et al. 2016 — *Benchmarking Streaming Computation Engines* (Yahoo, DEBS) → Storm/Flink/Spark
- Karimov et al. 2018 — *Benchmarking Distributed Stream Data Processing Systems* (ICDE) → Flink/Spark/Beam
- Lopez et al. 2016 — *Performance evaluation of open source data stream processing systems* (DEBS)

Most published benchmarks omit "Python baseline" — for an undergrad/MSc thesis, including it is a strength because it bounds the JVM-overhead question.

**Risk to flag in writing**: Storm/Beam absent. Justify: Storm largely deprecated post-Heron; Beam adds runner indirection without algorithmic insight. Scope decision, not omission.

### 3.3 Cluster size — **acceptable but document the ceiling**

3 nodes × 16 vCPU is small vs published benchmarks (Karimov used 16 m4.4xlarge). For a Bachelor's thesis this is fine if:

1. The throughput ceiling is reported explicitly (already done — 115k msg/s synthetic).
2. Saturation rates per engine are reported.
3. Cost-per-million-events is computed at *cluster scale*, not extrapolated to cloud SLAs.
4. The "1 Gbps LAN ceiling" is named (1 KB × 125 K msg/s = 125 MB/s).

Do NOT promise petabyte-scale conclusions.

### 3.4 Parameters under sweep — **mostly OK; tighten ε grid**

Current sweep plan (from `idea6_topk_routes.md` §9.1):

| Variable | Current values | Recommendation |
|---|---|---|
| Algo | exact, ss, mg, cms, lc | ✅ keep all 5 |
| ε | 0.001, 0.01, 0.05 | **Add 0.005, 0.02** — 5 points for cleaner curve |
| K | 5, 10, 50 | ✅ keep, but headline K=10 |
| Window | 1m/1s, 5m/10s, 30m/1m | ✅ keep, baseline 5m/10s |
| Rate | 1k, 10k, 100k, 1M rps | **Cap at saturation point per engine** — don't run combinations that already failed |
| Parallelism | 4, 8, 12 | ✅ keep |
| Slice | small, medium, large | ✅ keep |

**OFAT** (one factor at a time) around baseline `(Flink, SS, ε=0.01, K=10, 5m/10s, 100K rps, par=12, medium)` is the right strategy — avoids combinatorial explosion.

### 3.5 Dataset suitability — **strong**

1B rows of real bus GPS over 6 months is **larger than most published streaming benchmarks** use. Real workload skew (73% in HCM core) is a thesis strength — gives an honest non-uniform stream that exposes sketch weaknesses.

### 3.6 Gaps vs thesis-grade standards

| Standard | Status | Action |
|---|---|---|
| Reproducibility (seed, commit hash, slice id per run) | partial | Enforce in bench harness; checkpoint each run |
| Confidence intervals | missing | 5 runs per cell, report mean ± stdev |
| Failure test | missing | Add kill-TaskManager run (Phase 4) |
| Mergeability proof | missing | Add 2-partition merge run (Phase 4) |
| Related work | missing | Phase 5: write before results chapter |
| Threats to validity | missing | Phase 6 chapter |
| Engine fairness (parallelism normalized, warm-up periods, same payload, same key distribution) | partial | Phase 3 checklist |
| Visible artifacts (dashboards, screenshots, Spark/Flink UI snapshots) | partial | Phase 3 checklist |

---

## 4. Thesis structure (HCMUT template — `thesis_report/`, content to be rewritten fresh)

**Template**: HCMUT thesis class (`hcmut-thesis.cls`), source github.com/hoang-himself/hcmut-thesis. Bib: BibTeX + `plain` style, `refs/example.bib`. Figures path `graphics/`. Cross-refs via `cleveref` (`\Cref{...}`).

**Per user 2026-05-29 instruction**: existing prose in `chapters/main/*.tex` is **template-stub from upstream — discard and rewrite fresh** to match the real codebase scope. Keep file names + include chain from `thesis.tex`; replace all body content.

### 4.1 Chapter file mapping (rewrite plan)

| File | New chapter title (proposed) | Pages | Priority |
|---|---|---|---|
| `chapters/front/abstract.tex` | Abstract | 1 | P0 |
| `chapters/front/declaration.tex` | Declaration | 0.5 | P0 |
| `chapters/front/acknowledge.tex` | Acknowledgements | 0.5 | P2 |
| `chapters/main/overview.tex` | **Ch.1 Introduction** — motivation, problem, contributions, structure | 4–6 | P0 |
| `chapters/main/methodology.tex` | **Ch.2 Background** — streaming systems, watermarks, event-time, heavy-hitter problem definition | 5–7 | P0 |
| `chapters/main/sys-design.tex` | **Ch.3 Related Work** — 4 sketches lit review + 5 engine benchmarks lit review | 5–7 | P0 |
| `chapters/main/architecture.tex` | **Ch.4 System Design** — Kafka → engine → Doris pipeline, h3 keying, sink schemas | 4–6 | P0 |
| `chapters/main/technology_stack_main.tex` | **Ch.5 Technology Stack** — Kafka 4.1, Doris 4.0, Spark 3.5, Flink 1.20, RustFS, h3, sketches lib | 3–5 | P0 |
| `chapters/main/explanation_main.tex` | **Ch.6 Algorithms + Implementation** — 4 sketches theory + bounds, producer / Spark / Flink / Python jobs, bench harness | 6–8 | P0 |
| `chapters/main/eval.tex` | **Ch.7 Evaluation** — setup, Kafka capacity, engine throughput, e2e latency, P@K/ARE/τ accuracy, robustness, threats | 18–22 | P0 |
| (NEW) `chapters/main/discussion.tex` | **Ch.8 Discussion + Conclusion** — synthesis, recommendation, future work | 4–6 | P0 |
| `chapters/back/design-docs.tex` | App.A Doris DDL + Kafka topic configs | 2–3 | P1 |
| `chapters/back/test-suite.tex` | App.B Reproducibility — commands, seeds, commit hashes | 2–3 | P1 |
| (NEW) `chapters/back/figures.tex` | App.C Extra figures (per-rank ARE plots, raw timeseries) | 2–3 | P2 |

**Total target**: ~55–75 pages of body + ~5 pages appendices ≈ **60–80 pages**.

Add `\include{chapters/main/discussion}` line to `thesis.tex` (currently missing). Move bibliography below `discussion`.

### 4.2 Evaluation chapter sub-structure (`eval.tex` is largest)

Break into `\section`s, NOT separate files:

```
\chapter{Evaluation}
  \section{Experimental Setup}       % cluster, slices, methodology, OFAT design
  \section{Kafka Cluster Capacity}   % Layer 1 - fig1 (synthetic), fig3 (real JSON)
  \section{Engine Throughput}        % Layer 2 - fig4 (Spark), engine compare bar
  \section{End-to-End Latency}       % Layer 3 - fig5 (decomposition), fig8 (no-sink vs e2e)
  \section{Sink Throughput}          % fig6 Doris write
  \section{Steady-State Stability}   % fig7 batch timeseries
  \section{Top-K Accuracy}           % P@K, ARE, τ per (engine, algo, ε)
  \section{Memory + State Size}      % counter count, RocksDB on/off
  \section{Robustness}               % failure recovery, backpressure, skew, mergeability
  \section{Threats to Validity}      % cluster size, synthetic skew, single producer
```

### 4.3 Figure conventions

- Vector PDF for data plots (`plt.savefig(..., format='pdf')`); PNG only for UI screenshots.
- Save into `thesis_report/graphics/Evaluation/` (create subdir).
- Caption format: one-sentence "what" + one-sentence "takeaway".
- Label scheme: `fig:eval:kafka_capacity`, `fig:eval:engine_pareto`, `fig:eval:accuracy_eps_sweep`, etc.
- Reference via `\Cref{fig:eval:...}`.

### 4.4 Authorship of writing

- Per user 2026-05-29: free to delete and rewrite all existing prose.
- Co-author Quân status (B6 below) determines whether some chapters get reassigned. Default assumption: write entire thesis as Khải's authored work; Quân listed but content covered separately or merged later.

---

## 5. Execution roadmap (phases)

Each phase has: goal, prerequisites, concrete steps, exit criteria, checkpoint to write.

### Phase 0 — Sanity audit (do this in first follow-up session)

- Verify `stackie.gps_raw` still has 1B rows: `SELECT COUNT(*) FROM stackie.gps_raw;`
- Verify Kafka topic alive: `kafka-topics.sh --bootstrap-server stackie1:9092 --describe --topic ufms.telemetry`
- Verify Doris sink tables exist: `SHOW TABLES FROM ufms;`
- Verify Spark master/workers up: `curl stackie1:8090`
- Verify Flink JM up: `curl stackie1:8081`
- Run `uv sync` and confirm no version drift
- **Exit**: write `checkpoints/SESSION_<date>_phase0_sanity.md`

### Phase 1 — Oracle ground truth + slice freeze

**Goal**: deterministic top-K ground truth per slice, frozen forever.

- Materialize `ufms.topk_oracle` for `slice_medium` (7-day, 50-vehicle):
  ```sql
  CREATE TABLE ufms.topk_oracle (
      slice_id   VARCHAR(16),
      window_end DATETIME,
      cell_id    VARCHAR(20),
      true_cnt   BIGINT,
      true_rank  INT
  ) DUPLICATE KEY (slice_id, window_end)
    DISTRIBUTED BY HASH(slice_id) BUCKETS 8;
  -- populate via SELECT ... GROUP BY window(datetime), h3_cell ORDER BY count DESC
  ```
- Re-run h3 cell derivation matching the producer code exactly (NB: `y=lat, x=lon`).
- Verify count: total events in oracle = total events in slice (correctness invariant).
- Repeat for `slice_small` (smoke) and `slice_large` (P2, when time permits).
- **Exit**: oracle row counts logged, query plan saved, `slice_medium` row hash recorded.

### Phase 2 — Real-data sketch benchmark (the headline experiment)

Sweep around baseline `(Flink, SS, ε=0.01, K=10, 5m/10s, 100k rps, par=12, medium)`.

**Sweeps to run** (each 5 repetitions for CI):

| Sweep | Vary | Hold | Engines | Count |
|---|---|---|---|---|
| S1 ε | {0.001, 0.005, 0.01, 0.02, 0.05} | rest baseline | flink | 25 runs |
| S2 algo | {exact, ss, mg, cms, lc} | ε=0.01 | flink | 25 |
| S3 engine | flink \| spark \| python | ε=0.01, ss | all 3 | 15 |
| S4 rate | {1k, 10k, 100k, sat} | ss, ε=0.01 | all 3 | 4 × 3 × 5 = 60 |
| S5 K | {5, 10, 50} | ss, ε=0.01 | flink | 15 |
| S6 window | {1m/1s, 5m/10s, 30m/1m} | ss, ε=0.01 | flink | 15 |
| S7 parallelism | {4, 8, 12} | ss, ε=0.01 | flink, spark | 30 |

Total ≈ 185 runs × 5 min each ≈ 15 hours of cluster time. Spread over 2–3 sessions.

**Per-run protocol** (must follow exactly to be valid):
1. Drain Kafka topic (`kafka-consumer-groups.sh --reset-offsets`).
2. Truncate `ufms.topk_cells` rows for this `run_id`.
3. Start engine job, wait 60 s warm-up.
4. Start producer with target rate.
5. Run 5 min steady state.
6. Stop producer, wait until consumer lag = 0.
7. Capture state size, total emit count.
8. Stop engine job.
9. Compute accuracy via `bench/accuracy.sql` join vs `ufms.topk_oracle`.
10. Append row to `ufms.bench_results` with `run_id`, `engine`, `algo`, `epsilon`, `K`, `slice_id`, `parallelism`, `target_rps`, `actual_rps`, `p50_e2e_ms`, `p95_e2e_ms`, `p99_e2e_ms`, `precision_at_k`, `recall_at_k`, `are`, `tau`, `state_mb`, `cpu_pct_avg`, `mem_mb_avg`, `seed`, `commit_hash`.

**Checkpoint after every sweep**, not every run.

### Phase 3 — Engine fairness audit

Before publishing engine comparison, verify:

- [ ] All engines read same Kafka topic from same offset
- [ ] Same parallelism (par=12 = #partitions)
- [ ] Same payload format (JSON, ~300 B)
- [ ] Same window definition (5 min size, 10 s slide)
- [ ] Same sink semantics (Doris Stream Load 1 s batch)
- [ ] Same JVM heap / Python interpreter version
- [ ] Same warm-up duration (60 s)
- [ ] Same steady-state duration (5 min)
- [ ] Same producer seed → identical event ordering for SS state

Document as `evaluation_setup.tex` checklist; cite at start of results chapter.

### Phase 4 — Robustness experiments

- **Failure recovery**: at t=120 s, kill one Flink TaskManager / Spark executor; record lag spike + time-to-zero.
- **Backpressure**: at t=120 s, 2× producer burst for 30 s; record lag spike + recovery shape.
- **Adversarial skew**: synthetic stream where cell `A` = 99% of events; sweep ε; measure when sketches collapse.
- **Mergeability**: split producer into 2 parallel groups by partition range; merge sketches in a final operator; show no accuracy loss vs single-source.

**Exit**: 4 plots + 4 numeric tables.

### Phase 5 — Related work survey (Chapter 3)

Read + cite:

**Heavy hitters**:
- Metwally et al. 2005 (Space-Saving)
- Cormode & Muthukrishnan 2005 (Count-Min)
- Misra & Gries 1982
- Manku & Motwani 2002 (Lossy Counting)
- Cormode & Hadjieleftheriou 2008 — *Finding frequent items in data streams* (VLDB survey)
- Charikar, Chen, Farach-Colton 2002 (Count Sketch)

**Sliding-window variants** (cite as comparators, do NOT implement):
- Datar, Gionis, Indyk, Motwani 2002 (EH)
- Papapetrou, Garofalakis, Deligiannakis 2015 (ECM-sketch)

**Streaming engine benchmarks**:
- Chintapalli et al. 2016 (Yahoo Streaming Benchmark, DEBS)
- Karimov et al. 2018 (Berlin streaming benchmark, ICDE)
- Lopez et al. 2016 (DEBS)
- Carbone et al. 2017 (*State Management in Apache Flink*)

**Mobility / GPS streaming applications**:
- Stonebraker, Çetintemel, Zdonik 2005 — *The 8 requirements of real-time stream processing*
- Akidau et al. 2015 (*The Dataflow Model*, VLDB)
- At least 1 paper on streaming taxi/bus data (Uber/Didi/HCM if available)

Write each citation into `refs.bib`. One page per cluster.

### Phase 6 — LaTeX writing

Order: 4 → 5 → 7 → 8/9/10/11 (results, since data drives prose) → 12 → 3 → 2 → 13 → 1 → 14 → 00 → appendices.

Always write **after** the numbers exist, never before. Speculation in prose ages badly.

### Phase 7 — Polish + defense prep

- Diagrams as TikZ where possible (architecture, watermark progression, sketch operation).
- All figures regenerated headlessly from `bench/aggregate.py` so they remain reproducible.
- Spell check (`aspell -t -l en_US thesis/chapters/*.tex`).
- Bib check (no unused, no missing).
- Page count check.
- Generate slide deck (separate file).

---

## 6. Checkpoint protocol

`checkpoints/` is the multi-session log. Future sessions read it on startup.

```
checkpoints/
├── INDEX.md                   # one-line-per-checkpoint chronological log
├── _TEMPLATE.md               # template (do not edit content; copy when starting)
├── SESSION_2026-05-28_master_plan_created.md
└── SESSION_<date>_<topic>.md  # one per significant session
```

### 6.1 INDEX.md format

```
| Date | Session topic | Phase | Status | Checkpoint file |
|------|---------------|-------|--------|-----------------|
| 2026-05-28 | Master plan drafted | 0 | DONE | SESSION_2026-05-28_master_plan_created.md |
```

### 6.2 Per-checkpoint template fields

- **Session summary** (2–3 sentences)
- **Phase**: which Phase number from §5
- **What was done** (bullet list, file paths)
- **What was decided** (any new architectural / scoping choice)
- **State after session** (what is now true that wasn't before)
- **Blockers / open questions** (for the user to resolve)
- **Next steps** (numbered, ordered, concrete)
- **Commands run** (copy-paste from terminal, redacted creds)
- **Files created / modified** (path list)
- **Run IDs added to bench_results** (if any)

### 6.3 Updating MASTER_PLAN

If a session finds the plan wrong, update §2 (status audit) and §3 (suitability) in this file directly, and note the diff in the checkpoint.

Do NOT change §1 (thesis topic) or §4 (chapter structure) without explicit user approval — these are anchors.

---

## 7. Concrete next session prompt

When the user starts the next session, they can say:

> Continue thesis work per `THESIS_MASTER_PLAN.md`. Check `checkpoints/INDEX.md`, then begin Phase 0 sanity audit.

The assistant should:

1. Read `THESIS_MASTER_PLAN.md`.
2. Read last 3 entries in `checkpoints/INDEX.md`.
3. Identify current phase.
4. Confirm phase scope with user before executing.
5. Write a new checkpoint when done.

---

## 8. Risks the user should know

1. **Time budget**: Phase 2 alone (185 runs × 5 min) ≈ 15 cluster hours, plus overhead. Allow 2–3 calendar weeks of part-time work.
2. **Cluster contention**: if other students share the cluster, lock a maintenance window.
3. **LaTeX template**: VN universities often mandate a fixed template — get it before Phase 6 begins.
4. **Plagiarism / AI use**: declare assistant use in front matter per institution policy.
5. **Doris write contention** under high producer rates can throttle bench results — pre-warm tablets, batch ≥5000 rows per Stream Load.
6. **Cache invalidation**: if `stackie.gps_raw` gets reloaded mid-thesis, oracle becomes invalid → must re-run Phase 1.

---

## 9. Out of scope (explicit)

Do not do these unless user changes the scope:

- Implementing a novel sketch
- Comparing > 3 engines
- Cloud deployment (AWS / GCP)
- UI / mobile app on top
- HMM map-matching to bus routes (separate angle, not this thesis)
- More than 4 anomaly kinds (geometric speeding + teleport + idle + z-score)
- Real-time Grafana dashboard polish beyond defense screenshot quality

---

## 10. References anchor

See `refs.bib` (to be created in Phase 5). Master citations to include:

```
Metwally2005, MisraGries1982, CormodeMuthukrishnan2005, MankuMotwani2002,
CormodeHadjieleftheriou2008, ChintapalliEtAl2016, KarimovEtAl2018,
StonebrakerCetintemelZdonik2005, AkidauEtAl2015, CarboneEtAl2017
```

---

## 11. Version log of this plan

| Date | Author | Change |
|------|--------|--------|
| 2026-05-28 | Claude (caveman) + user | initial draft |
| 2026-05-29 | Claude (caveman) + user | added §1 co-authors + Stackie umbrella, §4 HCMUT template mapping + Khải/Quân split, §12 defense timeline, §13 bench_results ALTER, §14 new blockers B6–B8 |
| 2026-05-29 | Claude (caveman) + user | user: discard existing template prose, rewrite fresh. §1 reverted to streaming-focused title; §4 rewrote chapter mapping with single-owner rewrite plan + Ch.8 discussion file added; §14 closed B7+B8, opened B9+B10 |
| 2026-05-29 | Claude (caveman) + user | B6 closed (solo write), B9 closed (assistant decision: stg→real ALTER), B10 closed (Application-first title locked). §1 updated with final title + solo author; §14 all blockers CLOSED. |
| 2026-05-30 | Claude (caveman) + user | Added 5 evaluation figures (eps sweep, algo compare, engine compare, Pareto, capacity) to `eval.tex`; thesis.pdf rebuilt to 56 pages. |
| 2026-05-30 | Claude (caveman) + user | Created `INFRA_BENCHMARK_PLAN.md` — Phase 2.5 detailed spec for Kafka / Spark / Flink / Doris / E2E / Robustness infra benchmarks. ~82 cluster hours, 22 figures, new sink tables `infra_bench_results` + `e2e_latency`. |
| 2026-06-01 | Claude (caveman) + user | Created `TPCDS_BENCHMARK_PLAN.md` — analytical query benchmark across Spark+Iceberg / ClickHouse / Doris. ~3,600 query executions across SF=1/10/100. 7 figures. New result table `tpcds_bench.results`. Separate from streaming (Phase 2.5) thesis. |
| 2026-06-01 | Claude (caveman) + user | **TPC-DS cancelled** (cluster instability during T2 smoke). Created `COST_ANALYSIS_PLAN.md` — post-hoc operational cost analysis replacing TPC-DS chapter. Reuses existing `bench_results` + `infra_bench_results`. 3 pricing profiles (aws_ondemand/aws_spot/gcp_ondemand). 5 figures + 3 tables. New result table `ufms.cost_results`. |

---

## 12. Defense timeline (target 2026-10-01)

**18 weeks** from 2026-05-29 to 2026-10-01. Target: results frozen by 2026-08-15 (≈ 11 weeks), writing complete by 2026-09-15 (≈ 15 weeks), polish + slides last 2 weeks.

| Week | Phase | Goal | Checkpoint |
|---|---|---|---|
| 1 (06-02) | 0 | sanity audit, B1–B8 closed | SESSION_*_phase0 |
| 1–2 (06-09) | 1 | oracle ground truth slice_medium | SESSION_*_phase1_oracle |
| 1–2 (06-09) | 1.5 | ALTER `bench_results`, ALTER `topk_cells` if needed | SESSION_*_schema |
| 3–6 (07-07) | 2 | full sweep S1–S7 (~185 runs × 5 reps), 15 cluster hours | SESSION_*_sweep_S* (one per sweep) |
| 7 (07-14) | 3 | engine fairness audit, document deviations | SESSION_*_phase3 |
| 8–9 (07-28) | 4 | robustness (failure, skew, merge, backpressure) | SESSION_*_phase4 |
| 10 (08-04) | 5 | related work survey, bib entries | SESSION_*_phase5 |
| 11 (08-11) | — | freeze results, regenerate all figures | SESSION_*_freeze |
| 12–13 (08-25) | 6 | LaTeX write: eval chapter (Khải) | SESSION_*_latex_eval |
| 14 (09-01) | 6 | LaTeX write: sys-design extension + threats | SESSION_*_latex_sd |
| 15 (09-08) | 6 | LaTeX write: appendices + abstract | SESSION_*_latex_appx |
| 16 (09-15) | 7 | polish, spell, bib, supervisor review | SESSION_*_polish1 |
| 17 (09-22) | 7 | revise per supervisor feedback | SESSION_*_polish2 |
| 18 (09-29) | 7 | slide deck, defense rehearsal | SESSION_*_slides |

**Slack week**: 16 weeks of planned work in an 18-week window → 2 weeks buffer for blockers.

---

## 13. Schema work: ALTER `ufms.bench_results`

Current schema (verified 2026-05-29):

```
run_id, angle, engine, slice, parallelism, rate_rps, ts_start, ts_end,
records_in, records_out, processing_rate,
e2e_p50_ms, e2e_p95_ms, e2e_p99_ms,
cpu_pct_avg, rss_mb_avg, consumer_lag, watermark_k, notes
```

Missing fields needed by Phase 2 protocol:

```
algo, epsilon, k, window_size_s, slide_size_s,
precision_at_k, recall_at_k, are, kendall_tau,
state_mb, seed, commit_hash
```

**Proposed ALTER** (DO NOT execute without user confirmation — Doris ALTER on UNIQUE KEY table is non-trivial):

```sql
-- light_schema_change=true is set, so adding nullable cols should work
ALTER TABLE ufms.bench_results
  ADD COLUMN algo VARCHAR(16) NULL,
  ADD COLUMN epsilon DOUBLE NULL,
  ADD COLUMN k INT NULL,
  ADD COLUMN window_size_s INT NULL,
  ADD COLUMN slide_size_s INT NULL,
  ADD COLUMN precision_at_k DOUBLE NULL,
  ADD COLUMN recall_at_k DOUBLE NULL,
  ADD COLUMN are DOUBLE NULL,
  ADD COLUMN kendall_tau DOUBLE NULL,
  ADD COLUMN state_mb DOUBLE NULL,
  ADD COLUMN seed BIGINT NULL,
  ADD COLUMN commit_hash VARCHAR(40) NULL;
```

Alternative: a sibling table `ufms.bench_results_topk` that JOINs to `bench_results` via `run_id` — cleaner separation of streaming-benchmark from top-K-specific fields. Pick A (extend) or B (sibling) per user preference.

---

## 14. Updated blockers (closed B1–B5, opened B6–B8)

| ID | Question | Status | Resolution |
|---|---|---|---|
| B1 | Defense date | **CLOSED** | 2026-10-01 |
| B2 | LaTeX template | **CLOSED** | HCMUT thesis template at `thesis_report/` |
| B3 | Cluster window | **CLOSED** | available |
| B4 | gps_raw reload | **CLOSED** | not reloaded since 2026-05-15 |
| B5 | bench_results schema | **CLOSED — needs ALTER** | see §13 above |
| B7 | Stackie stack mismatch | **CLOSED (2026-05-29)** | user: existing template prose is upstream stub; delete + rewrite fresh matching real codebase. |
| B8 | Topic vs codebase alignment | **CLOSED (2026-05-29)** | rewrite intro to match streaming top-K + anomaly detection scope; ignore lakehouse-only framing. |
| B6 | Co-author Quân — role + ownership | **CLOSED (2026-05-29)** | user: solo write. Remove Quân from `\stuname{...}` in `thesis.tex` at Phase 6. |
| B9 | ALTER on UNIQUE KEY table | **CLOSED (2026-05-29) — assistant decision** | plan: (1) clone schema → `ufms.bench_results_stg`, (2) test ALTER on stg, (3) if green run on real, (4) if red use sibling table `ufms.bench_results_topk` JOINed via `run_id`. Document outcome in Phase 1.5 checkpoint. |
| B10 | Final thesis title | **CLOSED (2026-05-29)** | locked to Application-first framing — see §1. |

**All blockers closed.** Phase 1 work can begin. Phase 6 LaTeX writing unblocked.
