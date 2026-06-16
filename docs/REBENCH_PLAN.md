# Re-benchmark runbook: top-K busy cells (post message-ordering fix)

**Read this first.** It tells a fresh Claude Code session (or human) how to resume
and complete the top-K accuracy + performance re-benchmark, and how to know what
prior sessions already did. The source of truth for progress is the Doris
`bench_results` table, surfaced by `bench/rebench_status.py`.

## Why this re-benchmark exists

The streaming top-K pipeline was fixed so accuracy is deterministic and correct:
deterministic tie-break in every sketch (Python + the Flink JVM `Sketches.java`),
an emitted-window guard against a watermark late-drop/overwrite bug, and an
**accuracy mode** that replays events in event-time order through a
single-partition Kafka topic at parallelism 1. A smoke test confirmed exact/ss
now give P@K=1.0, ARE=0, identical across spark/python/flink. The old
`bench_results` rows (and the thesis figures built from them) were produced under
the buggy non-deterministic parallel path, so the accuracy sweeps must be re-run.

Related history: `bench/rerun_clean.sh` was the post-cryptominer clean re-run;
`bench_results_contaminated_20260609` is that archived contaminated set. This
re-bench is the next correction (message ordering), tracked separately by tag.

## START HERE for a new session

```bash
# 0. you are on a host with cluster access (e.g. stackie1, repo /home/stackie/DATN)
cd /home/stackie/DATN && git pull --ff-only

# 1. see what's done vs remaining (reads Doris, authoritative)
uv run python bench/rebench_status.py

# 2. read the tail of the session journal for narrative + gotchas
tail -n 60 bench/rebench/JOURNAL.md

# 3. check prerequisites (next section), then run the resumable sweep(s)
#    they SKIP cells already complete in Doris, so re-invoking after a crash is safe
ACCURACY=1 RUN_TAG=ord TARGET_REPS=2 WARM_UP_S=20 STEADY_STATE_S=150 \
  DRAIN_TIMEOUT_S=240 bash bench/run.sh --sweep rebench-acc --accuracy

RUN_TAG=perf bash bench/run.sh --sweep rebench-perf      # parallel perf phase

# 4. confirm + record
uv run python bench/rebench_status.py
#    append a dated entry to bench/rebench/JOURNAL.md (template at its top)
```

If the run is long, launch it in the background and poll `rebench_status.py`; the
skip-if-done logic means an interrupted sweep resumes exactly where it stopped.

## Prerequisites (verify before running)

- Cluster services up. Free RAM first if tight: stop the live demo
  (`bash cluster/live_demo.sh stop`) and any Streamlit; the harness already
  isolates spark/flink per run.
- `data/medium_sorted/` exists (time-sorted slice for ordered replay). Build if
  missing: `uv run python bench/extract_medium_sorted.py`.
- Oracle is the tie-break-aligned build:
  `uv run python bench/oracle_build.py --slice medium` (safe to re-run; MoW upsert).
- Flink `engines/flink/java/topkj.jar` was rebuilt after the `Sketches.java`
  tie-break change. If unsure, rebuild on the cluster:
  ```bash
  cd engines/flink/java
  javac -cp "classes:/opt/flink/lib/*:/home/stackie/.ivy2/cache/com.uber/h3/jars/h3-4.1.1.jar" -d classes topk/*.java
  jar cf topkj.jar -C classes .
  ```
- One-time safety snapshot before the first re-bench run (does NOT discard
  anything; throughput/infra/anomaly rows there stay valid):
  ```sql
  -- mysql -h stackie1 -P 9030 -u root -p'Stackie@DATN253' ufms
  CREATE TABLE bench_results_preorder_20260615 AS SELECT * FROM bench_results;
  ```

## The two regimes (modes)

Fixed for all runs: `K=10`, window 300 s, slide 10 s, watermark 30 s,
slice `medium`. `RUN_TAG` prefixes every `run_id` so a phase's rows are isolated
and figure-filterable.

### Accuracy phase — tag `ord` (deterministic)
- Mode: `ACCURACY=1` (ordered single-thread replay into `ufms.telemetry.acc`,
  1 partition, engine parallelism 1). Results are bit-identical per
  (engine, algo, ε), so `TARGET_REPS=2` = one value + one determinism check.
- Matrix (engines spark, python, flink; rate 100000):
  - **S1 ε-sweep**: algo `ss`, ε ∈ {0.001, 0.005, 0.01, 0.02, 0.05}.
  - **S2 algo-sweep**: algo ∈ {exact, ss, mg, cms, lc} at ε=0.01,
    **excluding flink×cms** (documented OOM: cms allocates a w×d table per
    sliding window).
  - **S3 engine comparison** is the (ss, ε=0.01) cells across the three engines,
    already produced by S1/S2 — a figure, not extra runs.
  - ≈ 26 unique cells × 2 reps ≈ 52 runs.

### Performance phase — tag `perf` (parallel)
- Mode: no accuracy mode (12-partition `ufms.telemetry`, parallelism 12),
  `PERF_REPS=5` (timing is non-deterministic; reps give CIs).
- Matrix: {spark, python, flink} × `ss` × rate ∈ {1000, 10000, 100000}
  (throughput baseline + saturation curve; e2e p95 latency comes from these).
- The accuracy columns of `perf` rows are meaningless and are never used for
  accuracy figures (the tag keeps them separate).

## run_id and tags

`run_id = <RUN_TAG>_<engine>_<algo>_eps<eps:.→p>_<rate>rps_k<K>_s<seed>_<ts>`
(e.g. `ord_spark_ss_eps0p01_100000rps_k10_s1_20260615_2210`). The harness writes
the same `run_id` to both `topk_cells` (per-window output) and `bench_results`
(per-run metrics), so both are filterable by `LIKE 'ord_%'` / `LIKE 'perf_%'`.

## Resumability and checkpoints

- **Doris is the checkpoint store.** `bench/rebench_status.py` derives, per cell,
  reps-done / target from `bench_results`; the `rebench-acc` / `rebench-perf`
  sweeps query the same and skip complete cells. Nothing else needs to be
  trusted — a crashed or un-journalled session is reconciled automatically.
- **`bench/rebench/JOURNAL.md`** is the human narrative layer: each session
  appends what it ran, the status snapshot, anomalies, and next steps. It records
  things Doris cannot (e.g. "flink TM OOM on cms, skipped", "freed RAM").

## Figures (after a phase completes)

```bash
uv run python bench/aggregate.py  --run-prefix ord_     # ε/engine quick figures
uv run python bench/viz_thesis.py --run-prefix ord_     # thesis accuracy figures
uv run python bench/aggregate.py  --run-prefix perf_    # throughput/saturation
```
`viz_thesis.py` defaults to all rows (legacy); pass `--run-prefix ord_` to use
only the clean ordered rows for the thesis accuracy figures.

## Success criteria (the re-bench is done when)

1. `rebench_status.py`: accuracy 100% at 2/2, performance 100% at 5/5.
2. Determinism: every `ord` accuracy cell has std(P@K)=0 across its 2 reps; for a
   spot cell, `topk_cells` rows for the two run_ids are byte-identical.
3. Sanity: all `ord` `exact` cells → P@K=1.0, ARE=0.
4. Cross-engine: ss@0.01 and exact@0.01 agree across spark/python/flink
   (ss/mg/lc identical if JVM parity holds; the known residual is Space-Saving
   eviction ties differing between Python and JVM hash-map order — flag, don't
   force).
5. Figures regenerate from the tagged rows without error.
6. `git diff` is harness + re-bench files only. **Do not commit unless asked**
   (the tree has concurrent thesis/anomaly edits).

## Notes
- Thesis text consequence: accuracy error bars are now 0 (deterministic). Say so.
- Throughput/latency conclusions do not depend on event order; the `perf` phase
  mainly refreshes numbers for consistency.
- If `STEADY_STATE_S=150` is too short for the single-thread ordered producer to
  finish 1.1M rows on a given run, raise it (env-overridable); the drain step
  waits for consumer lag 0 regardless.
