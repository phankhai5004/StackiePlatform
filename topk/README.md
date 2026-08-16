# `topk/` — the retired top-K busy-H3-cell axis

Everything belonging to the thesis's **first** axis, gathered in one place:
real-time detection of the top-K busiest H3 res-8 cells in the HCMC bus GPS
stream, using heavy-hitter sketches (Space-Saving, Misra-Gries, Count-Min,
Lossy Counting, plus an exact oracle) across PySpark Structured Streaming,
Flink DataStream, a Python + confluent-kafka baseline, and Dask.

## Status: retired, kept for reference

The thesis pivoted on 2026-06-20 to a **data-platform benchmark** (2-tier
warehouse vs lakehouse, plus a TPC-DS serving comparison). None of the top-K
material is in the thesis report any more, and the chapters that covered it are
no longer `\include`d in `thesis_report/thesis.tex`. The code was kept because
the measurements are real and the cluster runs are expensive to reproduce.

## This is a copy, not a move

Every file here also still exists at its original path in the parent repo, and
**the originals are the live ones**. `bench/run.sh`, the `stackie` package, the
live demo and the Grafana dashboards all still run from the repo root. Editing
a file in `topk/` changes nothing outside `topk/`, and vice versa. The two
copies will drift; when they disagree, the parent repo wins.

## Layout

The directory names mirror the parent repo so that every relative path inside
the scripts (`uv run python bench/oracle_build.py`, `engines/spark/topk.py`,
`cd "$(dirname "$0")/.."`) resolves the same way it does up there.

```
stackie/            bundled copy of the shared package subset this axis needs
  common.py           config + get_windows/ts_to_dt/stream_load/write_doris_df
  sketches/           make_sketch(algo, k, eps): ss | mg | cms | lc | exact
engines/
  spark/topk.py       PySpark Structured Streaming benchmark job
  spark/live_demo.py  processing-time live H3 demo (see caveat below)
  flink/topk.py       PyFlink DataStream (superseded by the Java job)
  flink/java/topk/    TopKJob.java + Sketches.java, the JVM job actually used
  python/topk.py      confluent-kafka single-process baseline
  dask/topk.py        Dask distributed batch (engine dropped from the study)
  producer/           Kafka replay producer (--csv-dir | --ordered-dir | --slice)
  oracle/             Spark exact-top-K ground truth -> ufms.topk_oracle
bench/                harness: run.sh + oracle/metrics/extract/viz/sampler scripts
cost/                 operational cost model (AWS/GCP pricing) + its figures
dashboard/live_app.py Streamlit + pydeck live map
cluster/              live_demo.sh, local_demo.sh, the two Grafana dashboards
doris/topk_tables.sql DDL for topk_cells, topk_oracle, bench_results,
                      cost_results, live_cells, live_metrics
docs/                 idea6_topk_routes.md (the axis spec), REBENCH_PLAN.md,
                      COST_ANALYSIS_PLAN.md, topk_algorithms.drawio
figures/              where the viz scripts write; generated figures not copied
```

## Self-containment

`stackie/` sits at the root of this tree, exactly where each script's existing
`sys.path.insert(0, <root>)` points, so `from stackie.common import ...` and
`from stackie.sketches import make_sketch` bind to the bundled copy rather than
to the parent repo's editable install. `pyproject.toml` makes `topk/` its own
uv project:

```bash
cd topk
uv sync
uv run python -c "import stackie.common as c; print(c.__file__)"   # -> topk/stackie/
```

pyspark is deliberately not a dependency; the Spark jobs take it from
`SPARK_HOME` under `spark-submit`, as they do in the parent repo.

## Running

Needs the cluster (Kafka + Doris + Spark). See `docs/BD_CLUSTER.md` in the
parent repo for hostnames and ports; every constant in `stackie/common.py` is
env-overridable.

```bash
mysql -h <FE> -P 9030 -u root -p < doris/topk_tables.sql   # once

uv run python bench/oracle_build.py --slice medium         # ground truth
bash bench/run.sh                                          # the OFAT sweeps S1-S7

spark-submit --master spark://stackie1:7077 engines/spark/topk.py \
    --algo ss --epsilon 0.005 --k 10 --run-id demo

uv run python bench/viz_thesis.py                          # figures -> figures/
```

## Known gaps

Paths adjusted relative to the originals (nothing else was changed):
`sys.path` depths in `engines/{python,producer,oracle}` (they pointed one level
short, which the editable install used to hide), the hardcoded `/home/stackie/DATN`
in `engines/dask/topk.py`, `bench/flink_gapfill.sh` and `bench/dask_sweep.sh`,
and every figure output directory, now `topk/figures/<Area>/` instead of
`thesis_report/graphics/<Area>/`.

Things this tree does not carry:

- **`engines/flink/java/topkj.jar`** is absent. It is a build artifact (`*.jar`
  is git-ignored) and only the two `.java` sources are here. Note that in the
  parent repo the anomaly-axis Java classes are compiled into that same jar, so
  a rebuild from these sources alone yields the top-K job only.
- **The anomaly axis.** `bench/run.sh` is copied whole and still contains its
  anomaly-axis `run_single` variant plus the `rerun_pivot`/`post_campaign`
  wiring, which reference `engines/{spark,python}/anomaly.py`,
  `bench/anomaly_metrics.py` and `bench/viz_anomaly.py`. Those live only in the
  parent repo. The top-K sweeps (`s1`..`s7`, `s1f`, `s2fsafe`, `rebench-acc`,
  `rebench-perf`) are self-contained; the anomaly phases are not.
- **Generated figures.** No PDFs or PNGs were copied. Regenerate with the `viz_*`
  scripts, which now write into `figures/`.
- **`hcmc_bus_routes.gpkg`** (4 MB) was not duplicated.
  `bench/bus_domain_analysis.py` falls back to the parent repo's copy, or set
  `GPKG_PATH`.
- **Data.** `data/` and `results/` are git-ignored in the parent repo and are not
  reproduced here. Rebuild a replay slice with `bench/extract_medium_sorted.py`.

Other things worth knowing before touching this code:

- **The live demo has no top-K dependency.** `engines/spark/live_demo.py`,
  `dashboard/live_app.py` and `cluster/live_demo.sh` do a plain per-batch
  `groupBy(cell_id)` and report the single busiest cell; there are no sketches
  and no sliding windows. They are included because they are the H3 bus-counting
  demo, but they are also **still live in the current thesis**, so treat the
  parent repo's copies as authoritative.
- **`bench/bus_domain_analysis.py` reads `topk_oracle`**, and
  `cluster/grafana_bus_domain_dashboard.json` reads the `hot_cells` /
  `route_traffic` / `bus_stops` / `bus_routes` tables it builds. A live dashboard
  therefore depends transitively on this retired axis.
- **`bench/run_fault_recovery.sh` and `bench/run_net_sweep.sh`** measure fault
  recovery and network sensitivity, but they do it *through* the top-K jobs and
  the `topk_cells` sink. Their figures were kept in the thesis;
  `bench/run_platform_fault.sh` in the parent repo is the replacement.
- **`bench_results` in Doris is the top-K results table.** The platform axis uses
  `platform_results`, the Kafka/Doris infra axis uses `infra_bench_results`.
  `bench_results_contaminated_20260609` is an archived contaminated run (a
  cryptominer was on the cluster from May 22 to Jun 7 2026); do not merge it in.
- **`EPSILON_DEFAULT` in `stackie/common.py` is dead.** Nothing imports it; the
  sketches always take `epsilon` explicitly.
- Credentials and the `stackie1/2/3` hostnames are checked in on purpose. This is
  a private thesis cluster, and on the bd cluster those names survive as
  `/etc/hosts` aliases.
