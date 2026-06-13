# Cost Analysis Report — DATN Thesis
**Generated**: 2026-06-01  
**Phase**: C1+C2+C3 complete

## Summary

Post-hoc operational cost analysis applied to existing bench_results (288 runs)
and infra_bench_results (65 runs). No new bench runs conducted.

## Pricing (2026-06-01 snapshot)

| Profile | CPU $/vCPU-hr | Mem $/GB-hr | Egress $/GB | Note |
|---------|---------------|-------------|-------------|------|
| aws_ondemand | 0.0630 | 0.00788 | 0.09 | r5.4xlarge; 0% drift |
| aws_spot | 0.02119 | 0.00265 | 0.09 | r5.4xlarge; +13% vs initial estimate |
| gcp_ondemand | 0.06551 | 0.00819 | 0.12 | n2-highmem-16; +11% vs initial estimate |

## Key Results (medium slice, n=3, MEASURED, aws_ondemand)

| Engine | $/1M events | $/day at 100K rps | $/day at 10M rps |
|--------|-------------|-------------------|------------------|
| Python | $9.5e-5 | $0.82 | $82 |
| Spark  | $3.6e-4 | $3.15 | $315 |

Spark 3.8× costlier than Python — driven by memory (cluster RSS ~8.9 GB vs
~0.6 GB), measured CPU only ~2× apart. Flink omitted (not re-instrumented).
Absolute costs ~20–70× below the earlier nominal model: rate-limited workload
sits far under provisioned capacity.

## Cost ROI of Sketch Algorithms (MEASURED state_mb)

Per-run compute cost varies only slightly across algos within an engine.
Real lever = **sketch state footprint** (Python baseline, sketch.to_bytes()
sampled per window):

| algo | state_mb |
|------|----------|
| exact | 23.5 |
| mg | 25.5 |
| lc | 24.7 |
| ss | 30.4 |
| **cms** | **509.4** |

Finding: at ~50-cell cardinality **exact is leanest**; Count-Min explodes
(22× — 2D array sized by ε,δ not key count). "Sketches save memory" is FALSE
here; crossover only at cardinality ≫ counter budget.

## Data Gaps (post-instrumentation)

- `cpu_pct_avg`, `rss_mb_avg`, `state_mb`: NOW MEASURED for spark+python (v3 runs,
  /proc sampling cluster-summed). Old rows + Flink remain nominal.
- `records_in`: still 0 for medium → estimated = rate_rps × runtime_s.
- Flink: not re-instrumented → nominal only, excluded from measured figs.
- `net_mbps_avg`: not in bench_results → egress_gb = 0.
- e2e latency: replay-offset garbage (event-time 2025 vs wall 2026) → Pareto
  x-axis ordinal-only (T-COST-8). Separate fix pending.

## Files

| File | Description |
|------|-------------|
| pricing_snapshot_2026-06-01.yaml | Verified cloud pricing rates |
| ddl_cost_results.sql | ufms.cost_results DDL |
| compute_costs.py | Main cost calculator (1059 rows → Doris) |
| viz_cost_per_event.py | Fig-cost-1, Fig-cost-2 |
| viz_sketch_roi.py | Fig-cost-3, Tab-cost-3 |
| viz_pareto.py | Fig-cost-4 |
| viz_projection.py | Fig-cost-5 |

## How to rerun

```bash
uv run python cost/compute_costs.py     # reloads cost_results (truncates first)
uv run python cost/viz_cost_per_event.py
uv run python cost/viz_sketch_roi.py
uv run python cost/viz_pareto.py
uv run python cost/viz_projection.py
cd thesis_report && pdflatex -interaction=nonstopmode thesis.tex && pdflatex -interaction=nonstopmode thesis.tex
```
