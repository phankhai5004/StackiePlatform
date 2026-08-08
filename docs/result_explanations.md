# Detailed explanations: two key questions from the Baseline vs Optimized benchmark

This document captures two questions that came up while analyzing
`perf_test/pipeline_comparison_figures.ipynb` — all numbers are from
`perf_test/results.jsonl` (12 real runs on the `stackie1-3` cluster, not
simulated).

**Naming convention**: "Optimized" = `gps_to_gtfs/release/` (vectorized),
"Baseline" = `gps_to_gtfs/optimized/` (the original pandas→PySpark port,
pre-vectorization) — the repo's own folder names are inverted from what a
reader would expect; see the first cell of
`pipeline_comparison_figures.ipynb` for the mapping.

---

## Issue 1 — Why does "3 node, constrained (8 cores)" beat "1 node (8 cores)" despite equal core counts?

### The actual numbers (from the notebook)

| Metric (Optimized / Baseline) | 1 node | 3 node constrained | Direction |
|---|---|---|---|
| Duration (Fig 2) | 215.6s / 9,221.3s | 156.9s / 8,739.3s | constrained **lower** — 27.2% / 5.2% |
| Throughput (Fig 1) | 3,582 / 83.8 rec/s | 4,924 / 88.4 rec/s | constrained **higher** — 37.5% / 5.5% |
| Cost, core-hours (Fig 3) | tracks duration | tracks duration | constrained **lower** |
| Stage 1 (Fig 4) | 19.4s / 19.1s | 13.3s / 13.6s | constrained **lower** — ~31% / ~29% |
| Stage 2 (Fig 4) | 146.1s / 9,156.9s | 104.6s / 8,687.2s | constrained **lower** — 28.4% / 5.1% |
| Speedup vs 1-node (Fig 5) | 1.00x / 1.00x | 1.37x / 1.06x | constrained **higher** |
| Vectorization multiplier (Fig 6) | 42.8x | 55.7x | constrained **higher** |

Both profiles use **exactly 8 cores** — the only difference is whether those
8 cores sit on one machine or are spread across three.

### Why "same 8 cores" doesn't mean "same execution environment"

**`local[*]` (1-node)**: driver and executor are **the same JVM process**.
All 8 cores live in that JVM's thread pool and are used directly to run task
code — none of them are set aside just for coordination.

**Distributed cluster (3-node constrained)**: driver and executor are two
separate JVM processes on separate machines. The driver gets 2 dedicated
cores for coordination (tracking tasks, gathering results, talking to the
Doris connector) — but during Stage 2 the driver barely computes anything,
so those 2 cores sit mostly **idle**. Only 6 cores (3 executors × 2 cores)
actually run `applyInPandas` tasks.

In other words: 1-node has **8 concurrent Python workers**; 3-node-constrained
has only **6**. Fewer workers, and it still wins — that's what needs
explaining.

### Four contention mechanisms from cramming 8 workers onto one machine

Each `applyInPandas` task spawns its own Python worker process. On 1-node,
those processes share **one physical machine** with:

1. **Shared L3 cache**: 8 heavy Python processes (crunching NumPy arrays or
   HMM loops) running concurrently continuously evict each other's data from
   L3 cache ("cache thrashing"), raising the cache-miss rate and forcing more
   frequent, much slower trips out to RAM.
2. **Shared memory bandwidth**: RAM has a fixed read/write throughput ceiling
   (GB/s) shared by the whole machine. 8 processes reading/writing large
   arrays simultaneously have to queue for that bandwidth.
3. **JVM garbage collection "stop-the-world" pauses**: on 1-node, the driver
   JVM — the *same* JVM coordinating all 8 workers — periodically has to
   freeze every thread to collect garbage, stalling all 8 workers along with
   it, even though the workers themselves don't need GC.
4. **Doris connector I/O threads**: the network threads writing via Doris
   Stream Load also compete directly with the 8 workers for CPU time on the
   same 8 physical cores.

On the distributed cluster, the 6 workers split 2-per-machine across 3
separate physical machines — each with its own L3 cache, its own memory
bandwidth, no driver JVM or GC interrupting it, no shared Doris I/O. Fewer
workers, but each one runs faster because it isn't fighting for shared
resources.

### Evidence this is an infrastructure effect, not an algorithm effect

Stage 1 (trip extraction) has **identical code** between the two pipelines
and never touches `gps_mapping.py` at all — yet it *also* improves by
~29-31% going from 1-node to 3-node-constrained, roughly matching Optimized's
Stage 2 improvement. That's strong evidence the distribution benefit is
**infrastructural** (escaping resource contention), not tied to whichever
algorithm Stage 2 happens to be running.

### Why the size of the improvement differs so much between the two pipelines

Optimized (27-37%) benefits far more than Baseline (~5%) because Stage 2's
workload character differs:

- **Optimized**'s vectorized NumPy operations are memory-bandwidth-hungry
  (continuous large-array reads/writes) — exactly the kind of work most
  throttled by single-machine memory contention, and the kind that gains the
  most from escaping it.
- **Baseline**'s scalar Python loop is bound by CPU instruction count
  (interpreter overhead), not memory bandwidth, so it's far less sensitive
  to this contention. Its ~5% gain is essentially just the generic
  "infrastructure tax" every workload pays (matching Stage 1's improvement).

This is also why the vectorization multiplier (Fig 6) *grows* from 42.8x to
55.7x under distribution — Optimized pulls further ahead because it's the
side that actually benefits from escaping resource contention.

---

## Issue 2 — The optimization principle behind Stage 2: why Optimized is 40-55x faster than Baseline

### The problem being solved

For each GPS point in one trip's trajectory (N points, ~500/trip), the
algorithm finds the best-matching route path segment among M segments
(~300/route), scored by `G = sqrt(G1 × G2)` (G1 = spatial probability, G2 =
transmission probability, which depends on the previously matched point).
Total logical work: N × M ≈ 150,000 comparisons per trip.

### Concrete code comparison

**1. Overall loop structure**

Baseline — both loop levels run in Python:
```python
for _, traj in bus_trajectory.iterrows():          # outer: N points
    for inx in range(num_points):                   # inner: M segments
        start_point = [paths.iloc[inx]['lat'], paths.iloc[inx]['lng']]
        result = spatial_probability(start_point, end_point, traj_geo, ...)
```

Optimized — only the outer loop stays in Python; the inner loop becomes one
NumPy call:
```python
start_points = paths[["lat","lng"]].to_numpy(dtype=float)[:-1]   # once, outside the loop
end_points   = paths[["lat","lng"]].to_numpy(dtype=float)[1:]

for _, traj in bus_trajectory.iterrows():           # outer loop only
    ver_lats, ver_lngs, G_1 = _spatial_probability_vectorized(
        start_points, end_points, traj_geo, ...       # all M segments, one call
    )
```

**2. The haversine distance function**

Baseline (`haversine_distance`) — takes 4 scalars, returns 1 scalar, uses
`math.sin/cos/atan2`. Optimized (`vectorized_haversine`) — takes 4 **arrays**,
returns 1 **array**, uses `np.sin/np.cos/np.arcsin`. One call processes all M
segment pairs instead of just one.

**3. Cutting the number of haversine calls**

Baseline calls `haversine_distance` ~5-6 times per segment (checking "does
the projection land on the segment" via a distance-sum equality
`s2e == s2v + v2e`, which costs 3 calls on its own). Optimized recognizes
this is **equivalent** to checking the projection parameter `t ∈ [0, 1]` —
already computed while projecting the point — so it drops those 3 redundant
calls entirely, leaving only 3 `vectorized_haversine` calls per trajectory
point (each processing the whole M-element array).

**4. Reading the `paths` table**

Baseline uses `paths.iloc[inx]['lat']` — a classic pandas anti-pattern; every
call pays type-checking and object-boxing overhead. Optimized converts the
whole table to NumPy arrays **once**, before the loop
(`paths[["lat","lng"]].to_numpy()`), then does raw array indexing from there.

### The principle behind why vectorization is faster (same algorithmic complexity, different constant factor)

The actual amount of "real computation" doesn't change — still N×M
comparisons. What changes is **the constant cost per unit of work**:

1. **Amortizing Python interpreter overhead**: every function call in
   CPython carries fixed overhead (bytecode dispatch, dynamic type checks,
   boxing scalars into objects, GC reference counting) — independent of how
   trivial the actual computation is. Calling a scalar function M times pays
   that overhead M times; a single NumPy call pays the "enter Python" cost
   once, with the loop over M elements running inside pre-compiled C code
   (a ufunc).
2. **Contiguous memory enables CPU cache locality and SIMD**: NumPy arrays
   store same-typed data in contiguous memory, letting the CPU prefetch
   efficiently and use SIMD instructions (processing several elements per
   instruction). Scattered Python objects on the heap have neither property.
3. **Eliminating repeated `.iloc[]` overhead**: the array conversion happens
   once, instead of hundreds of thousands of individual DataFrame accesses.
4. **Doing less work in the first place**: an algorithmic reduction (cutting
   3 of 6 haversine calls per segment) stacks on top of the vectorization
   gain.

### A plain-language analogy

Finding the nearest of 300 boxes, for 500 different positions. Baseline:
for each position, walk to each box one at a time, measure, record —
500×300 = 150,000 "walk over and measure" trips, most of the time spent
walking, not measuring. Optimized: stand still at each position and shout one
question that all 300 boxes hear at once, getting back all 300 distances at
once — still has to go through the 500 positions in order (each depends on
the previous one's result), but at each position it's one "shout to all of
them" instead of 300 separate walks.

---

## Issue 2b — Does it make sense to use NumPy inside PySpark?

**Yes — because NumPy and Spark operate at two different layers that don't
step on each other.**

### What the actual code shows

```python
stop_times_sdf = trajectory_sdf.groupBy("trip_id").applyInPandas(
    trip_processor, schema=STOP_TIMES_SCHEMA
)
```

`applyInPandas` splits the data by `trip_id` into groups (one group = one
trip's GPS points), handing each group to a worker to process independently.
Inside the processing function (`process_trip(pdf)` in `hmm.py`), **there is
no Spark API at all** — it's plain pandas/NumPy:

```python
def process_trip(pdf):        # pdf: a plain pandas DataFrame, one trip only
    mapped = bus_trajectory_mapping(paths=trip_path, bus_trajectory=pdf, ...)
    gps_df["hmm_state"] = viterbi(gps_df)
```

### Two layers, working in parallel

- **Outer layer — Spark**: distributes work **across** trips (~1,361/day)
  over the cluster — "embarrassingly parallel" since trip A doesn't depend
  on trip B.
- **Inner layer — NumPy**: speeds up processing **within** one trip — this
  is necessarily sequential (each point depends on the previous one), so
  Spark can't help at this layer at all.

### Why not just write map-matching directly in Spark SQL/DataFrame for all trips?

Spark DataFrames excel at set-based transformations (join, aggregate,
filter) — where one row's result doesn't depend on another row's result, so
the data can be split and processed independently across machines, then
combined.

Map-matching is different: computing GPS point #2 requires knowing which
segment point #1 matched, and at what exact projected location — this isn't
raw data already sitting in a column, it's the **computed output** of point
#1's own processing (comparing against 300 segments, computing Gaussian
probabilities, picking the best). Which means:

- The 500 points can't be split across machines and processed in parallel,
  because point #2 has to *wait* for point #1's result before it can even
  start — like a relay race where the next runner needs the baton from the
  previous one.
- SQL's window function (`LAG()`) can only fetch a **pre-existing column
  value** from the previous row — it can't compute an entire complex formula
  on the fly. To use `LAG()` here, point #1 would have to be fully computed
  and written out first, before point #2 could even begin — meaning 500
  sequential Spark "steps" for 500 points.
- Every Spark "step" (even just to add two numbers) carries large fixed
  overhead: task scheduling, driver-executor synchronization, Catalyst query
  optimization — overhead that vastly exceeds the actual computation. It's
  like calling an all-hands company meeting just to answer "what's 2+3".

Meanwhile, letting pandas/NumPy run the 500-step loop inside a **single**
process (no separate Spark sessions being opened per step) is far faster,
even though the loop itself still has to run sequentially.

### Tying this back to the benchmark results

This is exactly why Baseline only gains ~5% from distribution (the
bottleneck lives **inside** each trip, a place Spark's distribution can't
reach), while Optimized gains far more (27-37%) — because NumPy already
solved the inner bottleneck, letting Spark's distribution benefit (avoiding
resource contention, running more trips concurrently) actually come through.

**In short**: Spark handles "how many trips run at once" (parallelism across
independent units of work); NumPy handles "how fast each trip runs"
(vectorizing the sequential computation within one unit of work). Two
different problems, two different tools — and combining them this way is
exactly the standard pattern for `applyInPandas`/`pandas_udf` in PySpark.
