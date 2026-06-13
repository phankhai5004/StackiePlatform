# Thesis Figures Plan — Streaming GPS Anomaly Detection Benchmark

Target: **3,000 vehicles × 1 Hz = 3,000 msg/s sustained**, p99 e2e < 2s per `benchmark_kafka_spark_plan.md`.

## Story arc (3 layers)

```
Layer 1 (Kafka only)   →  Layer 2 (Kafka+Spark)  →  Layer 3 (Kafka+Spark+Doris)
  cluster ceiling          processing capacity        full e2e pipeline
```

Each figure answers one question. Avoid figures that mix narratives.

---

## Required figures (8)

### fig1 — Kafka cluster capacity ceiling (synthetic)
**Purpose**: establish raw Kafka cluster ceiling. Headroom vs thesis target.
**Test**: `kafka-producer-perf-test.sh`, 300B synthetic payload, acks=1, compression=zstd.
**Rates**: unlimited / 50k / 10k rps.
**Left panel**: throughput bar (k msg/s) + red dashed line at 3k thesis target.
**Right panel**: producer-side p50 / p99 / p99.9 latency.
**Thesis claim**: "Kafka cluster sustains 115k msg/s synthetic — 38× thesis target → ample headroom."
**Status**: ✅ existing CSVs valid (`thesis_kf_perf_unlimited_300b`, `_50k_300b`, `_10k_300b`).

### fig3 — Kafka realistic load (real UFMS JSON via CSV)
**Purpose**: confirm Kafka handles real UFMS payload at thesis rates *and* find saturation.
**Test**: `bench_kafka.py --mode realistic --slice ...` (CSV → 12-thread producer.py).
**Rates**: 3k / 10k / 30k / **unlimited** — current figure missing the saturation point.
**Slices**: medium for high rates (1.09M rows), large for sustained 3k (5M rows, 120s).
**Left panel**: actual rps achieved vs target (bar pairs).
**Right panel**: consumer-side p50/p99 latency (emit_t → consumer).
**Thesis claim**: "Real UFMS JSON saturates at ~X rps (vs 115k synthetic) — Python producer + JSON serialization is the bottleneck, not Kafka."
**Missing data**: need **unlimited rate** run (`--rate 0`) to find real saturation.
**Status**: ⚠️ need to add unlimited-rate run.

### fig4 — Spark throughput scaling (no Doris sink)
**Purpose**: Spark Structured Streaming keeps up with input rate.
**Test**: `bench_spark.py --no-doris-sink` at 3k / 10k / 20k rps, medium slice, 21 cores.
**X-axis**: target rate. **Y-axis**: input_rps vs processed_rps (grouped bars).
**Thesis claim**: "Spark processedRPS ≥ inputRPS up to 20k rps — no backpressure within thesis window."
**Status**: ✅ existing data valid.

### fig5 — End-to-end latency decomposition (Kafka → Spark → Doris)
**Purpose**: where does the 10-15s e2e latency come from?
**Test**: `bench_spark.py` with Doris sink at 3k/10k/20k rps.
**Stacked bars** per rate: `kafka_wait_ms` (= trigger_interval − batch_duration) + `add_batch_ms` (Spark transform) + `doris_write_ms` (sink).
**Thesis claim**: "10s trigger dominates latency budget. Doris write adds ~3s at 10k rps. Reducing trigger to 1s halves e2e p99."
**Status**: ✅ existing data valid (need to add stacked view, may already be plotted as line/bar).

### fig6 — Doris write throughput (rows/sec confirmed in sink)
**Purpose**: Doris sink keeps up with Spark output → no sink backpressure.
**Test**: same e2e runs.
**Left panel**: `doris_write_rps` per batch over time (line chart per rate).
**Right panel**: avg Doris write throughput (k rows/s) at each rate + thesis target line.
**Thesis claim**: "Doris write sustains X k rows/s — sink not the bottleneck."
**Status**: ✅ existing data valid.

### fig7 — Batch timeseries (steady-state stability)
**Purpose**: show no monotonic backlog growth, no batch_duration drift.
**Test**: e2e at 10k rps (the headline run).
**4 stacked panels over batch_id**: input_rps, processed_rps, batch_duration_ms, consumer_lag.
**Thesis claim**: "Steady state within 2 batches. Lag stays at 0. processed ≥ input every batch."
**Status**: ✅ existing data valid.

### fig8 — No-sink vs e2e overhead (cost of Doris sink)
**Purpose**: quantify Doris write cost vs pure Spark processing.
**Test**: compare paired runs at same rate.
**Grouped bars at 3k/10k/20k**: e2e p99 latency vs no-sink p99 latency.
**Thesis claim**: "Doris sink adds ~3-5s p99 latency. Trigger interval still dominates."
**Status**: ✅ existing data valid.

---

## Drop or merge

### fig2 (latency-only Kafka perf) — already merged into fig1
Single combined throughput+latency view tells the cluster-capacity story without duplication.

### Avoid
- Total rows counts (not comparable across runs with different durations — already addressed in fig6 fix).
- Per-vehicle plots (out of scope for system benchmark; belongs in algorithm chapter).

---

## Missing tests — must run before regenerating

```bash
# fig3 saturation point: unlimited-rate realistic test
uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice medium --rate 0 --duration 60 \
    --run-id thesis_kf_medium_unlimited

uv run python bm_kafka_spark/bench_kafka.py \
    --mode realistic --slice large --rate 0 --duration 120 \
    --run-id thesis_kf_large_unlimited
```

After both runs, regenerate fig3:
```bash
uv run python bm_kafka_spark/viz_results.py --prefix thesis_
```

---

## Final thesis figure inventory

| Fig | Title | Layer | Question answered |
|-----|-------|-------|-------------------|
| 1 | Kafka cluster capacity (synthetic) | 1 | What's the raw ceiling? |
| 3 | Kafka realistic load (real JSON) | 1 | Where does real workload saturate? |
| 4 | Spark throughput scaling | 2 | Does Spark keep up? |
| 5 | E2E latency decomposition | 3 | Where does latency come from? |
| 6 | Doris write throughput | 3 | Is the sink the bottleneck? |
| 7 | Batch timeseries (10k rps) | 3 | Is the system stable? |
| 8 | No-sink vs e2e cost | 2+3 | What does Doris add? |

7 figures total. fig2 dropped (merged into fig1).

---

## Thesis narrative — putting figures in order

1. **fig1** → Kafka cluster has ample capacity (38× target headroom).
2. **fig3** → Real UFMS JSON saturates earlier than synthetic — Python producer is the real-world bottleneck, not the broker.
3. **fig4** → Spark Structured Streaming processes faster than input at all tested rates.
4. **fig8** → Adding Doris sink costs ~3-5s p99 latency.
5. **fig5** → Of the total e2e latency, 10s trigger dominates; Doris write is a smaller component.
6. **fig6** → Doris sink keeps up — not the bottleneck.
7. **fig7** → Pipeline runs in steady state with no backlog buildup.

**Pass criteria checklist** (per `benchmark_kafka_spark_plan.md` §2.11):
- [ ] processedRPS ≥ inputRPS at 3k (verify fig4)
- [ ] e2e p99 < 2s — ❌ currently ~13s due to 10s trigger; need 1s trigger run to confirm
- [ ] consumer_lag = 0 (verify fig7)
- [ ] 0 dropped rows (verify e2e summaries)
- [ ] 0 doris_write_errors

### Optional next test
If time permits: **1s trigger run** at 3k rps to satisfy p99 < 2s pass criterion.
```bash
uv run python bm_kafka_spark/bench_spark.py \
    --slice medium --rate 3000 --duration 180 \
    --trigger-s 1 --run-id thesis_sp_e2e_3k_t1s --max-cores 21
```
Add as fig9 or replace fig5's 3k bar with the 1s-trigger version.
