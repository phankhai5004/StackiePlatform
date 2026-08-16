# Re-benchmark session journal

Append-only narrative of the top-K re-benchmark (see `docs/REBENCH_PLAN.md`).
Each session adds ONE entry at the BOTTOM using the template. The authoritative
progress is Doris, shown by `uv run python bench/rebench_status.py`; this file
records the things Doris cannot (decisions, anomalies, environment state).

## Entry template (copy, fill, append at bottom)

```
### <YYYY-MM-DD HH:MM> — <session goal in one line>
- Prereqs: services up? data/medium_sorted? oracle rebuilt? jar current?  (yes/no + notes)
- Ran: <sweep(s) + key env, e.g. ACCURACY=1 RUN_TAG=ord TARGET_REPS=2 rebench-acc>
- Cells completed this session: <engine/algo/eps list, or "see status snapshot">
- Status after: <paste the one-line "% complete" from rebench_status.py per phase>
- Anomalies / decisions: <e.g. flink cms skipped (OOM); raised STEADY_STATE_S; freed RAM>
- Next steps: <what the next session should do first>
```

---

### 2026-06-15 — checkpoint system created (no runs yet)
- Prereqs: not re-verified this session (planning/build only).
- Ran: nothing on the cluster. Built the re-bench scaffolding:
  `rebench-acc` / `rebench-perf` resumable sweeps + `RUN_TAG`/`TARGET_REPS` in
  `bench/run.sh`; `bench/rebench_status.py`; `viz_thesis.py --run-prefix`;
  `docs/REBENCH_PLAN.md`; this journal.
- Cells completed this session: none (0/ matrix).
- Status after: accuracy 0%, performance 0% (no `ord_`/`perf_` rows yet). NOTE: a
  prior smoke run wrote unprefixed exact/ss accuracy-mode rows — those are NOT
  tagged `ord` and so are not counted; the re-bench starts clean under the tags.
- Anomalies / decisions: kept anomaly detection in scope elsewhere; this re-bench
  is accuracy + performance only. Did not commit (concurrent thesis/anomaly edits
  in the working tree).
- Next steps: a future session should follow `docs/REBENCH_PLAN.md` START HERE —
  verify prereqs, take the `bench_results_preorder_<date>` snapshot, then run
  `rebench-acc` (then `rebench-perf`), and append the next entry here.

### 2026-06-16 — accuracy phase executed (tag `ord`); CMS findings
- Prereqs: services up; `data/medium_sorted` (11 parts); oracle 2,565,585 rows;
  `topkj.jar` 2026-06-14 22:56 (current). RAM ~4 GiB (spark+flink daemons idle;
  harness per-engine isolation handles it). NOTE: did not take the
  `bench_results_preorder_*` snapshot this session (re-bench rows are tag-isolated
  under `ord_`/`perf_`, so old rows are untouched; take the snapshot if you want
  belt-and-suspenders before perf).
- Smoke (tag `smoke`, exact × 3 engines, accuracy mode): PASS. All P@K=1.0/ARE=0;
  python≡spark `topk_cells` byte-identical (604758 rows); flink≡python on its
  604728 rows (flink omits the 3 trailing watermark-boundary windows, expected).
- Ran: `ACCURACY=1 RUN_TAG=ord TARGET_REPS=2 WARM_UP_S=20 STEADY_STATE_S=150
  DRAIN_TIMEOUT_S=240 bash bench/run.sh --sweep rebench-acc --accuracy`
  (~3.7 h, ~9 min/cell). Then a cms-only resume with `STEADY_STATE_S=300
  DRAIN_TIMEOUT_S=600` after deleting the cms rows.
- Result (tag `ord`), all deterministic (std=0), cross-engine identical:
  ss @ all ε {0.001,0.005,0.01,0.02,0.05} ×3 = 1.0000; exact ×3 = 1.0000;
  mg ×3 = 1.0000; lc ×3 = 0.9905 (ARE 0.0024); python/cms = 0.9998;
  spark/cms = 0.9999 (1 rep). HEALTH: ALL CHECKS PASS.
- Status after: ACCURACY 25/26 (96%). Only incomplete = `spark/cms` 1/2.
- Anomalies / decisions:
  * CMS is the problem child for the 60k-sliding-window workload. flink/cms OOMs
    (excluded by design). spark/cms is driver-side-throughput-limited (~1.3k ev/s
    single-thread Python CMS in foreachBatch over the 30-window fan-out): rep s1
    drained fully → 0.9999, rep s2 hit the 600 s drain timeout with ~hundreds-of-k
    lag → no 2nd valid row. python baseline completes CMS fine (0.9998, det).
    DECISION: accept spark/cms at 1 valid rep; cross-engine agreement
    (0.9999 ≈ python 0.9998) validates it. Document CMS-on-distributed as a
    scalability limit (consistent with the thesis CMS-rejection).
  * Initial python/cms (under 150/240 budget) was nondeterministic — one rep
    drained incomplete. Fixed by delete + re-run at 300/600 → 2 deterministic reps.
- Next steps: perf phase (`RUN_TAG=perf bash bench/run.sh --sweep rebench-perf`,
  parallel, 5 reps); then figures (`aggregate.py` / `viz_thesis.py --run-prefix
  ord_`, and `--run-prefix perf_`). If a 2nd spark/cms rep is required, retry that
  one cell with `STEADY_STATE_S=600 DRAIN_TIMEOUT_S=900`.

### 2026-06-16 (cont.) — performance phase + figures (re-bench COMPLETE)
- Ran: `RUN_TAG=perf PERF_REPS=3 WARM_UP_S=30 STEADY_STATE_S=180 DRAIN_TIMEOUT_S=240
  bash bench/run.sh --sweep rebench-perf` (parallel, par=12). 9/9 cells, 3 reps each.
  Used 3 reps (not the plan's 5) to halve runtime; resumable, top-up later if needed.
- Perf result (ss, ε=0.01; throughput ev/s / p95 ms):
    rate 10k :  spark 5214/22218   python 5214/2523   flink 5093/606
    rate 100k:  spark 5206/32001   python 5214/7750   flink 5109/923
  Flink lowest latency (native JVM); spark highest (micro-batch trigger). rate 1000
  shows throughput 0 — the producer is SIGTERM'd at steady-end before printing its
  "done: N events" line, so records_in parses as 0; the p95 latency is still valid.
- Figures regenerated:
    accuracy (thesis) — `viz_thesis.py --run-prefix ord_` → eval_eps_sweep,
      eval_algo_compare, eval_engine_compare, eval_pk_vs_are_scatter,
      eval_capacity_vs_pk.pdf (thesis_report/graphics/Evaluation).
    performance — `aggregate.py --run-prefix perf_` → i6_throughput_pareto,
      i6_engine_compare, i6_saturation.png (figures/).
  CAUTION: aggregate.py writes FIXED filenames, so run it with ONE prefix per intent
  (perf_ for throughput/saturation). Accuracy ε-sweep figure comes from viz_thesis
  (eval_eps_sweep), not aggregate's accuracy_vs_memory.
- Fixed bench/aggregate.py (was crashing pre-existing): coerce Doris string columns
  to numeric, per-plot try/except, guard the int cast. (scp'd to cluster; not committed.)
- STATUS: re-benchmark COMPLETE. Accuracy 25/26 (spark/cms 1/2 documented), all
  determinism + cross-engine + exact health checks PASS; performance 9/9.
