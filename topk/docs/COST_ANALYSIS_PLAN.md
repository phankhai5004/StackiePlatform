# COST ANALYSIS PLAN — Replace TPC-DS Chapter

**Status**: v1 (2026-06-01). Replaces TPC-DS scalability benchmark (cancelled — cluster instability).
**Owner**: thesis author solo. Defense 2026-10-01.
**Inputs**: existing `ufms.bench_results` + `ufms.infra_bench_results` rows (no new cluster bench needed).
**Outputs**: thesis chapter "Operational Cost Analysis" + 5 figures + 3 tables.

---

## §1 Goals

Thesis question → "what operational cost per unit work for each engine × algo combo?"

5 sub-questions:

- **Q1 (infra $)**: $/1M events ingested per engine (Spark vs Python baseline vs Doris sink).
- **Q2 (algo $)**: $/run per sketch algo at fixed ε. Sketch ROI = `$exact - $sketch`.
- **Q3 (memory $)**: state size × instance-hr → $ saved by sketches at scale.
- **Q4 (latency-cost frontier)**: Pareto plot $/1M events vs p99 latency.
- **Q5 (projection)**: extrapolate cost at 10× / 100× ingest rate using linear scaling assumption + named caveats.

Out of scope: real cloud deployment, capex amortisation, ops time, GPU.

---

## §2 Why this replace TPC-DS

- TPC-DS crash on 3-node cluster (memory pressure, Iceberg metadata bloat, ClickHouse merge stalls).
- Cost analysis = derivative metric. Reuse measured data → no new bench.
- Defensible thesis story: "sketch saves X% memory → Y% cloud cost at projected scale Z."
- Reviewer challenge "no real measurement" → answer "runtime + memory measured on real cluster; only pricing external."

---

## §3 Data sources

### 3.1 `ufms.bench_results` (top-K accuracy table, already filled n=10 per cell)

Useful cols → cost derivation:

| Col | Use |
|-----|-----|
| `ts_end - ts_start` | runtime_s |
| `rss_mb_avg` | memory_gb_hr = rss_mb_avg/1024 × runtime_s/3600 |
| `cpu_pct_avg` | vcpu_hr = (cpu_pct_avg/100) × runtime_s/3600 × n_cores_assigned |
| `records_in`, `processing_rate` | events processed |
| `state_mb` | sketch state footprint |
| `engine`, `algo`, `epsilon`, `k` | grouping keys |

### 3.2 `ufms.infra_bench_results` (Kafka/Spark/Doris infra)

Useful cols:

| Col | Use |
|-----|-----|
| `cpu_pct_avg`, `cpu_pct_max` | vcpu_hr |
| `rss_mb_avg`, `rss_mb_max` | memory_gb_hr |
| `throughput_rps` | events processed |
| `net_mbps_avg` | egress_gb |
| `disk_io_mbps_avg` | disk_io_gb |

### 3.3 External pricing snapshot

Pin to date 2026-06-01. Sources cite explicit URL + retrieval date in thesis bibliography.

- **AWS on-demand** (us-east-1): r5.4xlarge $1.008/hr (16 vCPU, 128 GiB → closest match to stackie node 16 vCPU/15 GiB)
- **AWS spot** (us-east-1): r5.4xlarge ~$0.30/hr (3.3× discount)
- **GCP on-demand**: n2-highmem-16 $0.945/hr
- **S3 storage**: $0.023/GB-month (Standard)
- **EBS gp3**: $0.08/GB-month
- **Egress**: $0.09/GB (AWS standard)
- **MSK Kafka**: kafka.m5.large $0.21/hr/broker (managed Kafka SKU)

Pricing snapshot file → `cost/pricing_snapshot_2026-06-01.yaml`.

---

## §4 Cost model

### 4.1 Per-run cost formula

```
cost_run_usd = (
    vcpu_hr * cpu_rate_usd_per_vcpu_hr +
    memory_gb_hr * mem_rate_usd_per_gb_hr +
    egress_gb * egress_rate_usd_per_gb +
    disk_io_gb * io_rate_usd_per_gb
)
```

Where:

```
vcpu_hr = (cpu_pct_avg / 100) * runtime_hr * n_cores_assigned
memory_gb_hr = (rss_mb_avg / 1024) * runtime_hr
egress_gb = (net_mbps_avg * runtime_s) / 8000  # bits→bytes, kafka inter-broker excluded
disk_io_gb = (disk_io_mbps_avg * runtime_s) / 8000
```

Rates derive from r5.4xlarge baseline → per-vCPU + per-GB-RAM split:

```
cpu_rate_usd_per_vcpu_hr  = 1.008 / 16 = 0.0630
mem_rate_usd_per_gb_hr    = 1.008 / 128 = 0.00788  # over-pessimistic for memory-bound, see §12
egress_rate_usd_per_gb    = 0.09
io_rate_usd_per_gb        = 0.00 (assume EBS IOPS in price)
```

### 4.2 Per-1M-event derived metric

```
cost_per_1m_events = cost_run_usd / (records_in / 1e6)
```

Primary thesis metric. Engine-comparable.

### 4.3 Sketch ROI

```
roi_pct = (cost_exact - cost_sketch) / cost_exact * 100
```

Per algo × ε cell, averaged over n=10 reps.

### 4.4 Projection model (Q5)

Linear extrapolation:

```
cost_projected(target_rps) = cost_per_1m_events * (target_rps * 86400 / 1e6)
```

Caveats: ignores nonlinear coordination overhead, GC pressure, network saturation. Declared in TtV.

---

## §5 File layout

```
cost/
├── pricing_snapshot_2026-06-01.yaml      # AWS+GCP rates pinned
├── compute_costs.py                       # main calculator → ufms.cost_results
├── ddl_cost_results.sql                   # CREATE TABLE
├── viz_cost_per_event.py                  # Q1 figure
├── viz_sketch_roi.py                      # Q2 + Q3 figures
├── viz_pareto.py                          # Q4 Pareto frontier
├── viz_projection.py                      # Q5 extrapolation
├── cost_report.md                         # auto-generated summary
└── README.md                              # how to rerun
```

---

## §6 Output table DDL

```sql
CREATE TABLE ufms.cost_results (
    run_id            VARCHAR(50) NOT NULL,
    source_table      VARCHAR(32) NOT NULL,  -- 'bench_results' or 'infra_bench_results'
    engine            VARCHAR(20),
    algo              VARCHAR(16),
    epsilon           DOUBLE,
    test_id           VARCHAR(16),
    runtime_s         DOUBLE,
    vcpu_hr           DOUBLE,
    memory_gb_hr      DOUBLE,
    egress_gb         DOUBLE,
    disk_io_gb        DOUBLE,
    records_in        BIGINT,
    cost_compute_usd  DOUBLE,
    cost_egress_usd   DOUBLE,
    cost_io_usd       DOUBLE,
    cost_total_usd    DOUBLE,
    cost_per_1m_usd   DOUBLE,
    pricing_profile   VARCHAR(16),          -- 'aws_ondemand', 'aws_spot', 'gcp_ondemand'
    pricing_date      DATE,
    notes             VARCHAR(256)
)
ENGINE=OLAP
DUPLICATE KEY(run_id, source_table)
DISTRIBUTED BY HASH(run_id) BUCKETS 4
PROPERTIES("replication_num"="1");
```

---

## §7 Figures + tables

### Figures (5)

1. **Fig-cost-1** Bar: $/1M events per engine (Spark / Python / Doris-sink), 3 profiles overlaid (on-demand / spot / GCP).
2. **Fig-cost-2** Stacked bar: cost breakdown (compute / memory / egress / io) per engine.
3. **Fig-cost-3** Heatmap: $/run for algo × ε, with sketch ROI annotated.
4. **Fig-cost-4** Pareto: x=p99 latency, y=$/1M events, points per engine×algo.
5. **Fig-cost-5** Line: projected $/day at 1×, 10×, 100× current rate.

### Tables (3)

1. **Tab-cost-1** Pricing snapshot (SKU → $/hr, retrieved 2026-06-01).
2. **Tab-cost-2** Per-engine totals: runtime, vCPU-hr, mem-GB-hr, $ total, $/1M events (mean ± std n=10).
3. **Tab-cost-3** Sketch ROI table: algo × ε → ROI%, $-saved-per-1M-events.

---

## §8 Methodology — strict order

1. **Pricing pin**: write `pricing_snapshot_2026-06-01.yaml`. Cite URL + retrieval date per SKU.
2. **DDL**: create `ufms.cost_results` table.
3. **Compute**: `compute_costs.py` reads `bench_results` + `infra_bench_results` → writes `cost_results` rows.
4. **Validation**: spot-check 3 cells manually. Verify formula → expected magnitude.
5. **Viz**: 5 fig scripts → PDF under `thesis_report/graphics/COST/`.
6. **Tex injection**: replace TPC-DS chapter in `thesis_report/chapters/main/eval.tex` § (after Top-K Accuracy, before Discussion).
7. **TtV append**: extend Threats to Validity § with cost-model caveats.

---

## §9 Per-run protocol — N/A

No new bench. Reuse all `bench_results` + `infra_bench_results` rows already collected. Pure post-hoc analysis.

If user later wants new measurement (e.g. egress not captured in old runs), flag as gap, propose targeted re-run.

---

## §10 Pricing profiles (3 scenarios)

Always emit 3 cost columns per row for sensitivity:

| Profile | CPU $/vCPU-hr | Memory $/GB-hr | Egress $/GB | Note |
|---------|---------------|----------------|-------------|------|
| aws_ondemand | 0.0630 | 0.00788 | 0.09 | r5.4xlarge on-demand us-east-1; 0% drift |
| aws_spot | 0.02119 | 0.00265 | 0.09 | r5.4xlarge spot us-east-1; **+13% drift from v1 estimate** (was 0.0188/0.00234) |
| gcp_ondemand | 0.06551 | 0.00819 | 0.12 | n2-highmem-16 us-central1; **+11% drift from v1 estimate** (was 0.0591/0.00738) |

**Updated 2026-06-01**: spot and GCP rates verified via instances.vantage.sh and economize.cloud. Both drifted >10% from initial plan estimates. Rates above are actuals. See `cost/pricing_snapshot_2026-06-01.yaml`.

All 3 profiles computed + reported side by side (C1 closed: no single default). Tab-cost-2 shows 3 columns; figures overlay all 3.

---

## §11 Risks + mitigations

| Risk | Mitigation |
|------|------------|
| Bare-metal ≠ cloud overhead (no virt cost, no noisy neighbor) | Declare in TtV. State cost is conservative lower-bound. |
| RSS overstates working set (caches) | Use `rss_mb_avg` not `rss_mb_max`; document. |
| CPU% on hyperthreaded host inflated | Cap `cpu_pct_avg` at 100% per logical core; document. |
| Egress not measured for old runs | `net_mbps_avg` exists in `infra_bench_results` but NULL in `bench_results`. Set 0 for top-K runs, document gap. |
| Pricing changes after defense | Pin snapshot date; cite URL + retrieval timestamp. |
| Reviewer "this is arithmetic not measurement" | Frame as "post-hoc cost projection" not "measured cloud cost"; explicit in §1. |
| Linear projection at 100× wrong | Declare in TtV. Add coordination/saturation note. |
| Spark per-executor memory ≠ rss_mb_avg (driver+executors) | Sum across stackie1/2/3 RSS for engine='spark'; document. |

---

## §12 Threats to Validity additions

Append to `thesis_report/chapters/main/eval.tex` TtV §:

- T-COST-1: cost model uses public cloud rates; bare-metal cluster has different cost structure (capex/opex split, no virt overhead).
- T-COST-2: memory pricing derived from r5.4xlarge bundled rate; pure memory-optimised SKUs may yield 30% lower $/GB-hr.
- T-COST-3: egress 0 for top-K runs (not measured); inflates relative cost of egress-heavy engines (none in this study).
- T-COST-4: linear scale projection at 10×/100× ignores coordination overhead, GC, network saturation.
- T-COST-5: pricing snapshot 2026-06-01; rates volatile.

---

## §13 Out of scope

- Real cloud deployment.
- Capex amortisation, ops eng time, on-call.
- GPU.
- Reserved instance commits beyond 1yr.
- Multi-region failover cost.

---

## §14 Anti-goals

- No claim "engine X is Y$ cheaper in production" — claim is "given measured runtime+memory, cost extrapolation = X$".
- No new bench runs unless gap surfaces.
- No retroactive `bench_results` edits.

---

## §15 Open decisions (C-prefix) — ALL CLOSED 2026-06-01

- **C1** [CLOSED]: compute ALL 3 profiles (aws_ondemand, aws_spot, gcp_ondemand). Emit all 3 cost cols per row. No single default — report shows all three side by side.
- **C2** [CLOSED]: include BOTH `bench_results` top-K runs AND `infra_bench_results` infra-layer runs.
- **C3** [CLOSED]: Spark cost = per-node sum (sum RSS + cpu across stackie1/2/3). Closer to measurement.
- **C4** [CLOSED]: Doris sink cost = separate line item (own row, source_table tag).
- **C5** [CLOSED]: projection scale max = 100× (with named TtV caveat T-COST-4).

---

## §16 Phased roadmap

| Phase | What | Effort | Output |
|-------|------|--------|--------|
| C0 | Plan (this doc) | 1h | `COST_ANALYSIS_PLAN.md` |
| C1 | Pricing pin + DDL + compute_costs.py | 3h | `cost_results` populated |
| C2 | Validation + viz scripts | 4h | 5 figs as PDF |
| C3 | TeX inject + TtV append | 2h | eval.tex updated, PDF compiles |
| C4 | Supervisor review + revisions | 2h | sign-off |

Total ≈ 12h. Comfortable before defense.

---

## §17 Sonnet handoff prompt

```
Begin Cost Analysis per /home/stackie/DATN/COST_ANALYSIS_PLAN.md.
TPC-DS effort cancelled (cluster instability). All §15 decisions C1-C5 must
be confirmed in chat before phase C1.

Read latest 3 checkpoints in checkpoints/INDEX.md first.

Phase C1 — Pricing + DDL + compute:
  1. Write cost/pricing_snapshot_2026-06-01.yaml. SKUs + URLs + retrieval date.
     Profiles: aws_ondemand, aws_spot, gcp_ondemand (§10).
  2. Apply cost/ddl_cost_results.sql to Doris ufms DB (§6).
     CONFIRM IN CHAT before applying.
  3. Write cost/compute_costs.py:
     - Read bench_results (top-K runs) + infra_bench_results (Kafka/Spark/Doris).
     - Compute vcpu_hr, memory_gb_hr, egress_gb, disk_io_gb per §4.1.
     - For each row × 3 pricing profiles → emit cost_results row.
     - Use stream_load via HTTP 8030 (follow FE→BE redirect with auth re-attach).
  4. Spot-check 3 cells manually (e.g. Spark+Exact medium, Python+SS ε=0.001,
     Doris D1 sweep). Print computed numbers, eyeball magnitude.

Phase C2 — Visualisation:
  5. cost/viz_cost_per_event.py — Fig-cost-1 (bar, 3 profiles).
  6. cost/viz_sketch_roi.py — Fig-cost-3 (heatmap) + Tab-cost-3 numbers.
  7. cost/viz_pareto.py — Fig-cost-4 (Pareto p99 vs $).
  8. cost/viz_projection.py — Fig-cost-5 (1×/10×/100× projection).
  9. Save PDFs to thesis_report/graphics/COST/.

Phase C3 — Tex injection:
  10. Insert new section in eval.tex between Top-K Accuracy and Discussion.
      Title "Operational Cost Analysis". Subsections per Q1-Q5 (§1).
  11. Append T-COST-1..5 to Threats to Validity (§12).
  12. Recompile PDF; verify 5 figs render + 3 tables formatted.

CRITICAL:
  - Confirm cluster mutations (DDL) in chat before applying.
  - No new bench runs.
  - Caveman mode active in checkpoints; SQL/code/commits normal.
  - Write SESSION_<date>_cost_phase_c1.md, _c2.md, _c3.md per checkpoint protocol.
  - Stop after C1 spot-check if numbers look wrong (off by 10× = formula bug).
```

---

## §18 Bibliography additions

- AWS EC2 on-demand pricing page (URL, retrieval 2026-06-01)
- AWS EBS gp3 pricing page (URL, retrieval 2026-06-01)
- AWS data transfer pricing page (URL, retrieval 2026-06-01)
- GCP Compute Engine pricing page (URL, retrieval 2026-06-01)
- AWS MSK Kafka pricing page (URL, retrieval 2026-06-01)

Cite as web references in Vancouver/IEEE per HCMUT bibliography style.

---

## §19 Version log

| Date | Version | Note |
|------|---------|------|
| 2026-06-01 | v1 | Initial plan. Replaces TPC-DS chapter. |
