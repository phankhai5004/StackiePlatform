# Anomaly-axis evaluation runbook (remaining tasks)

How to execute the four open tasks of the literature-grade anomaly evaluation. The
offline foundation is already done and validated (`bench/anomaly_ts_metrics.py`,
`bench/nab_eval.py`, `bench/anomaly_correctness.py --c2`, harness A3/A4 + sampler fix).
What remains needs the cluster (A1/A2, C1) or builds on cluster outputs (B2, viz/thesis).

Tasks:
- **18 - A1/A2 cluster sweeps** (5 reps): detector-quality + engine-comparison.
- **19 - C1 cross-engine agreement**.
- **20 - B2 concept-drift study**.
- **21 - viz + thesis writeup**.

Conventions: local checkout is `/home/khai/Desktop/StackiePlatform`; the **cluster repo
is `stackie1:/home/stackie/DATN`** (separate checkout, divergent git history). All
cluster commands run over SSH as root unless noted; the benchmark itself runs as the
`stackie` user (`su stackie -c '...'`).

---

## 0. Cluster prep (once, before any cluster run)

These come from hard-won ops lessons (see the `cluster-ops-quirks` memory). Skipping any
of them is how the validation run failed the first three times.

```bash
# 0.1 Sync the new/changed code to the cluster repo, preserve ownership
cd /home/khai/Desktop/StackiePlatform
rsync -a bench/anomaly_ts_metrics.py bench/nab_eval.py bench/anomaly_correctness.py \
        bench/anomaly_drift.py bench/run.sh bench/sample_resources.py bench/viz_anomaly.py \
        stackie1:/home/stackie/DATN/bench/
rsync -a engines/flink/java/anomaly/ stackie1:/home/stackie/DATN/engines/flink/java/anomaly/
ssh stackie1 'chown -R stackie:stackie /home/stackie/DATN/bench /home/stackie/DATN/engines'

# 0.2 Deps (river + scikit-learn already added to pyproject; safe to re-run)
ssh stackie1 "chown -R stackie:stackie /home/stackie/DATN/.venv; su stackie -c 'cd /home/stackie/DATN && uv sync 2>&1 | tail -4'"

# 0.3 Checkpoint dir writable by stackie (Spark foreachBatch)
ssh stackie1 'chmod 1777 /tmp/checkpoints; chown -R stackie:stackie /tmp/checkpoints'

# 0.4 Repo output dirs owned by stackie (results/figures/graphics)
ssh stackie1 'chown -R stackie:stackie /home/stackie/DATN/results /home/stackie/DATN/figures /home/stackie/DATN/thesis_report/graphics 2>/dev/null || true'

# 0.5 Spark cluster: start workers AS ROOT (stackie has no inter-node SSH keys), verify
ssh stackie1 'export SPARK_HOME=/opt/spark JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
  su - stackie -c "/opt/spark/sbin/start-master.sh" >/dev/null 2>&1
  for h in stackie1 stackie2 stackie3; do
    ssh $h "SPARK_HOME=/opt/spark JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 /opt/spark/sbin/start-worker.sh spark://stackie1:7077" >/dev/null 2>&1
  done; sleep 12
  curl -s localhost:8090/json/ | python3 -c "import sys,json;d=json.load(sys.stdin);print(\"aliveworkers=\",d[\"aliveworkers\"],\"cores=\",d[\"cores\"])"'
# expect aliveworkers=3 cores=21

# 0.6 Flink cluster: start as root, verify 3 TM / 12 slots (ps, not pgrep -- pgrep self-matches)
ssh stackie1 'export FLINK_HOME=/opt/flink JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
  /opt/flink/bin/start-cluster.sh >/dev/null 2>&1; sleep 10
  curl -s localhost:8081/overview | python3 -c "import sys,json;d=json.load(sys.stdin);print(\"TM=\",d[\"taskmanagers\"],\"slots=\",d[\"slots-total\"])"'

# 0.7 Rebuild the Flink anomaly job into the jar if Detectors/AnomalyJob changed
ssh stackie1 "su stackie -c 'cd /home/stackie/DATN/engines/flink/java &&
  javac -cp \"/opt/flink/lib/*:topkj.jar\" -d classes anomaly/Detectors.java anomaly/AnomalyJob.java &&
  jar uf topkj.jar -C classes anomaly && echo jar-updated'"
```

Already in place (do not redo): `speed_anomaly_oracle` (medium, 3.28M rows, 4.67%
positives); `cell_anomalies` / `anomaly_results` with `run_id VARCHAR(64)`.

**Accuracy mode** (deterministic quality runs) needs the ordered-replay slice
`data/medium_sorted`:
```bash
ssh stackie1 'test -d /home/stackie/DATN/data/medium_sorted && echo present ||
  su stackie -c "cd /home/stackie/DATN && uv run python bench/extract_medium_sorted.py"'
```

---

## 18. A1/A2 cluster sweeps (5 reps)

Two passes per the thesis methodology split: **quality under accuracy mode**
(deterministic ordered replay, par=1, so engines are comparable bit-for-bit) and
**systems under parallel mode** (12 partitions, realistic load).

### 18.1 New Doris table for the time-series metrics

`anomaly_results` already stores point P/R/F1 + ROC-AUC. Add a sibling for the
time-series-aware metrics (range PR, AUC-PR, detection latency):
```sql
CREATE TABLE IF NOT EXISTS ufms.anomaly_ts_results (
  run_id VARCHAR(64) NOT NULL, engine VARCHAR(16), detector VARCHAR(16),
  threshold DOUBLE, slice VARCHAR(16),
  precision_val DOUBLE, recall_val DOUBLE, f1 DOUBLE, pa_f1 DOUBLE,
  roc_auc DOUBLE, auc_pr DOUBLE,
  range_precision DOUBLE, range_recall DOUBLE, range_f1 DOUBLE,
  n_events BIGINT, n_missed BIGINT, mean_latency DOUBLE, median_latency DOUBLE,
  ts DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP
) UNIQUE KEY (run_id) DISTRIBUTED BY HASH(run_id) BUCKETS 4 PROPERTIES ('replication_num'='2');
```
Apply: `ssh stackie1 'mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -e "<DDL>"'`
(create it directly, not via the file -- a multi-statement file load failed silently
before; single CREATEs work).

> TODO (small): give `bench/anomaly_ts_metrics.py` a `--write` flag that stream_loads its
> aggregate into `anomaly_ts_results`. Until then, capture its JSON per run (18.4).

### 18.2 Quality sweeps (accuracy mode, 5 reps)

```bash
ssh stackie1 'su stackie -c "cd /home/stackie/DATN &&
  ACCURACY=1 RUNS=5 WARM_UP_S=30 STEADY_STATE_S=300 DRAIN_TIMEOUT_S=180 \
  A1_ENGINES=\"spark python\" \
  nohup bash bench/run.sh --sweep a1 > /tmp/a1_quality.log 2>&1 & echo pid=\$!"'
# Flink covers only the 3 Java detectors (no hst); run it separately:
ssh stackie1 'su stackie -c "cd /home/stackie/DATN &&
  ACCURACY=1 RUNS=5 WARM_UP_S=30 STEADY_STATE_S=300 \
  A1_ENGINES=\"flink\" A1_DETECTORS=\"ewma_z welford_z pagehinkley\" \
  nohup bash bench/run.sh --sweep a1 > /tmp/a1_flink.log 2>&1 & echo pid=\$!"'
```
A2 quality reuses the A1 `ewma_z` cells (no separate run), exactly as top-K S3 shares
cells with S1/S2.

### 18.3 Systems sweep (parallel mode, 5 reps)

Throughput / latency / CPU / RSS for the engine comparison. Parallel (not accuracy):
```bash
ssh stackie1 'su stackie -c "cd /home/stackie/DATN &&
  RUNS=5 WARM_UP_S=60 STEADY_STATE_S=300 ANOMALY_ENGINES=\"spark python flink\" \
  nohup bash bench/run.sh --sweep a2 > /tmp/a2_systems.log 2>&1 & echo pid=\$!"'
```
Per-engine service isolation in `run.sh` brings up only the engine under test and shuts
the other (spark<->flink); python runs with both down. Flink is heaviest (start last).

### 18.4 Post-process time-series metrics per run

After the sweeps, score each run with the TS metrics and collect:
```bash
ssh stackie1 'su stackie -c "cd /home/stackie/DATN &&
  for rid in \$(mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 ufms -N -e \
      \"SELECT DISTINCT run_id FROM cell_anomalies WHERE engine IN (\\\"spark\\\",\\\"python\\\",\\\"flink\\\")\"); do
    uv run python bench/anomaly_ts_metrics.py --run-id \$rid --slice medium > results/idea6/\$rid/ts_metrics.json 2>/dev/null
  done; echo done"'
```

### 18.5 Estimate, monitoring, verification

- Scale: A1 = (4 det x 2 eng + 3 det x flink) x 5 = 55 runs; A2 systems = 3 x 5 = 15.
  Each ~6-10 min -> roughly 8-12 h. Run phased and unattended; each `run.sh` invocation
  is its own process, so an abort does not kill later phases.
- Monitor: `ssh stackie1 'tail -5 /tmp/a1_quality.log; mysql ... -e "SELECT engine,detector,COUNT(*) FROM anomaly_results GROUP BY engine,detector"'`.
- **Verify**: 5 reps per (engine, detector) cell; `cpu_pct_avg`/`rss_mb_avg` now non-null
  (sampler fix); accuracy-mode reps bit-reproducible (identical P@K/F1 across seeds);
  CIs tight. If a cell has 0 joined rows -> check `run_id` length (must be <=64) and that
  `speed_anomaly_oracle` slice matches.

---

## 19. C1 cross-engine flag agreement

Goal: under identical ordered input, the three engines must emit near-identical flags.
This is a **correctness** check (the detectors are deterministic), not an accuracy one.

Requires a dedicated accuracy-mode A2 so all engines consume the same event order:
```bash
ssh stackie1 'su stackie -c "cd /home/stackie/DATN &&
  ACCURACY=1 RUNS=1 WARM_UP_S=30 STEADY_STATE_S=300 ANOMALY_ENGINES=\"spark python flink\" \
  nohup bash bench/run.sh --sweep a2 > /tmp/c1_runs.log 2>&1 & echo pid=\$!"'
# then:
ssh stackie1 "su stackie -c 'cd /home/stackie/DATN &&
  uv run python bench/anomaly_correctness.py --c1 --detector ewma_z --slice medium'"
```
Output: pairwise `engine vs engine: agree/total flags (pct)`.

**Verify / interpret**: expect > 99% agreement. Residual disagreements are expected at
(a) detector warmup boundaries, (b) float rounding, (c) windows where a cell sits exactly
on the threshold. Investigate only if agreement is materially below ~99% -- that would
signal a logic divergence (e.g., Java vs Python tie handling), which C2 (already PASS at
5e-8 on raw scores) says should not happen. Report the agreement number and the
explanation in the thesis correctness subsection.

---

## 20. B2 concept-drift study

Shows the online-learning value batch models lack: detectors re-baseline as a cell's
normal speed drifts across the day (rush hour), and Page-Hinkley flags the drift point.

### 20.1 Build `bench/anomaly_drift.py` (not yet written)

Spec:
- Pick 2-3 busy cells (from `ufms.hot_cells`) with a clear diurnal speed pattern.
- Query `stackie.gps_raw` for one full busy day (e.g. `event_date='2025-06-20'`),
  compute per-cell sliding-window mean speed (reuse the two-pointer in
  `bench/anomaly_oracle.py:collect_window_means`, or a simple resample to the slide grid).
- For each cell, run `ewma_z` (adaptive, alpha forgetting) and `welford_z` (all-history,
  slow to adapt) prequentially; record baseline (`_mean`) trajectory + flags.
- Run `pagehinkley` as an explicit drift detector; record the windows where it fires.
- Metrics: false-positive rate in the post-drift regime **with** EWMA forgetting vs
  **without** (Welford), to quantify adaptation; count Page-Hinkley drift points vs known
  rush-hour onsets.
- Figure -> `thesis_report/graphics/Anomaly/eval_anomaly_drift.pdf`: per-cell mean-speed
  curve, the two detector baselines tracking it, flag markers, PH drift lines. Mirror the
  matplotlib rcParams in `bench/viz_doris.py`.

### 20.2 Run (offline, only Doris read)

```bash
ssh stackie1 "su stackie -c 'cd /home/stackie/DATN &&
  uv run python bench/anomaly_drift.py --date 2025-06-20 --n-cells 3'"
rsync -a stackie1:/home/stackie/DATN/thesis_report/graphics/Anomaly/eval_anomaly_drift.* \
        /home/khai/Desktop/StackiePlatform/thesis_report/graphics/Anomaly/
```

**Verify**: EWMA's post-drift FP rate is lower than Welford's (adaptation works); PH
drift points line up with the morning/evening peaks, not random.

---

## 21. Visualization + thesis writeup

### 21.1 Extend `bench/viz_anomaly.py`

Add figures (the fetch/agg scaffold already exists):
- **ROC + PR curves** per detector, from stored `cell_anomalies.score` joined to
  `speed_anomaly_oracle.label` (sklearn `roc_curve`, `precision_recall_curve`). One A1
  run per detector has the full curve already.
- **Range-vs-point bars**: point F1 vs range-F1 vs PA-F1 per detector -- visually makes
  the point-adjustment-inflation argument.
- **Detection-latency bars**: mean/median latency per detector (from `anomaly_ts_results`
  and NAB).
- **NAB panel**: bar chart from `results/nab/nab_results.csv` (external validity).
- **Throughput knee** (A4): throughput + p95 latency vs input rate per engine.
- **Drift** figure is produced by `anomaly_drift.py` (20).

Run + pull:
```bash
ssh stackie1 "su stackie -c 'cd /home/stackie/DATN && uv run python bench/viz_anomaly.py'"
rsync -a stackie1:/home/stackie/DATN/thesis_report/graphics/Anomaly/ \
        /home/khai/Desktop/StackiePlatform/thesis_report/graphics/Anomaly/
```

### 21.2 Bib entries (`thesis_report/refs/thesis.bib`)

Add: `Tatbul2018` (Precision and Recall for Time Series, NeurIPS 2018),
`Lavin2015NAB` (Evaluating Real-Time Anomaly Detection Algorithms -- NAB, IEEE ICMLA
2015), `Kim2022` (Towards a Rigorous Evaluation of Time-Series Anomaly Detection, AAAI
2022), `Gama2013` (On Evaluating Stream Learning Algorithms, prequential). `Tan2011HST`,
`Karimov2018`, `Chintapalli2016` already present.

### 21.3 Thesis sections (`thesis_report/chapters/main/`)

- `methodology.tex` -> extend the anomaly subsection: evaluation **protocol**
  (prequential test-then-train, cite Gama; accuracy-mode determinism; >=5 reps + 95% CI);
  the **metric set** (point P/R/F1 + ROC-AUC + AUC-PR + range-based PR, cite Tatbul; PA-F1
  reported only with the inflation caveat, cite Kim); the **two ground truths** (bus
  oracle + NAB, cite Lavin); drift and correctness methodology.
- `eval.tex` -> in the existing Online Speed-Anomaly section: replace the single-rep A1/A2
  tables with **mean +/- std over 5 reps**; add a **B1 NAB external-validity table**
  (the numbers already in `results/nab/`), the **B2 drift figure**, **C1/C2 correctness**
  results, and the ROC/PR + latency + range-vs-point figures.
- `eval.tex` Threats to Validity -> add: oracle circularity (mitigated by NAB), window
  autocorrelation (overlapping slides -> prefer AUC/range over point-F1), single feature
  (speed only), point-adjustment inflation, LAN-only time sync (relative latency only),
  small-cluster throughput ceiling, NAB-scoring debate.
- House style: no em/en dashes, straight quotes.

### 21.4 Build

```bash
cd /home/khai/Desktop/StackiePlatform/thesis_report
pdflatex -interaction=nonstopmode thesis.tex && bibtex thesis && \
  pdflatex -interaction=nonstopmode thesis.tex && pdflatex -interaction=nonstopmode thesis.tex
grep -nE "undefined|Citation .* undefined" thesis.log | head
```
**Verify**: exit 0, no undefined references/citations, new figures embedded.

---

## Suggested order

1. Cluster prep (0).  2. Apply `anomaly_ts_results` DDL (18.1).  3. A1/A2 sweeps (18) -
   the long pole, run phased + monitored.  4. C1 (19) - quick, after the accuracy-mode A2.
   5. B2 drift (20) - offline, can run in parallel with the sweeps.  6. viz + thesis (21).

The offline results (NAB, cross-impl, the metric module) already stand on their own and
need none of the above -- they are the thesis's strongest credibility pieces.
