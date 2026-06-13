"""
Benchmark: Pure Python vs PySpark on top-300 vehicles by GPS count.
Measures throughput, latency, P@K accuracy, memory at capacity=1000.

Usage:
    uv run python benchmark_compare.py
    uv run python benchmark_compare.py --vehicles 300 --capacity 1000 --engine both
    uv run python benchmark_compare.py --engine python   # skip Spark
    uv run python benchmark_compare.py --engine spark
"""
import argparse
import gc
import sys
import time
import tracemalloc
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, ".")

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S,
    get_windows, geo_to_h3, ts_to_dt,
)
from stackie.sketches import make_sketch

START_DATE = "2025-06-16"
END_DATE   = "2025-06-22"
K          = 10
ALGOS      = ["exact", "ss", "mg", "cms", "lc"]


# ── helpers ───────────────────────────────────────────────────────────────────

def get_top_vehicles(n: int) -> list:
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT,
                           user=DORIS_USER, password=DORIS_PASS,
                           database="stackie",
                           cursorclass=pymysql.cursors.Cursor)
    with conn.cursor() as cur:
        cur.execute(
            "SELECT vehicle FROM gps_raw "
            "WHERE event_date BETWEEN %s AND %s "
            "GROUP BY vehicle ORDER BY COUNT(*) DESC LIMIT %s",
            (START_DATE, END_DATE, n),
        )
        vehicles = [r[0] for r in cur.fetchall()]
    conn.close()
    print(f"[bench] top-{n} vehicles selected ({len(vehicles)} found)")
    return vehicles


def stream_events_pymysql(vehicles: list):
    """
    Generator — yields (t, cell) in time order, one row at a time.
    Fetches day-by-day to avoid Doris query timeout on large vehicle sets.
    """
    import pymysql
    from datetime import date, timedelta

    placeholders = ",".join(["%s"] * len(vehicles))

    start = date.fromisoformat(START_DATE)
    end   = date.fromisoformat(END_DATE)
    day   = start
    while day <= end:
        day_str = day.isoformat()
        conn = pymysql.connect(
            host=DORIS_FE, port=DORIS_MYSQL_PORT,
            user=DORIS_USER, password=DORIS_PASS,
            database="stackie",
            cursorclass=pymysql.cursors.SSCursor,
            init_command="SET query_timeout=600",
        )
        # Fetch without ORDER BY (cheaper Doris scan), sort in Python per day
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT datetime, x, y FROM gps_raw "
                f"WHERE event_date = %s "
                f"  AND vehicle IN ({placeholders})",
                (day_str, *vehicles),
            )
            rows = cur.fetchall()
        conn.close()
        rows.sort(key=lambda r: r[0])   # sort by datetime in Python
        for t, x, y in rows:
            yield int(t), geo_to_h3(float(y or 0), float(x or 0))
        del rows
        day += timedelta(days=1)


def compute_accuracy(completed: dict, k: int) -> dict:
    """Compare each algo vs exact. Returns {algo: {p_at_k, are, windows}}."""
    oracle = completed["exact"]
    metrics = {}
    for algo in ALGOS:
        common = set(completed[algo]) & set(oracle)
        if not common:
            metrics[algo] = {"p_at_k": 0.0, "are": 0.0, "windows": 0}
            continue
        tp = total_are = 0.0
        n_are = 0
        for we in common:
            pred = {c for c, _ in completed[algo][we]}
            true = {c for c, _ in oracle[we]}
            tp += len(pred & true) / k
            td = dict(oracle[we])
            for c, est in completed[algo][we]:
                if c in td and td[c] > 0:
                    total_are += abs(est - td[c]) / td[c]
                    n_are += 1
        metrics[algo] = {
            "p_at_k":  tp / len(common),
            "are":     total_are / n_are if n_are else 0.0,
            "windows": len(common),
        }
    return metrics


# ── Python engine ─────────────────────────────────────────────────────────────

def run_python(vehicles: list, capacity: int) -> dict:
    print(f"\n[python] streaming events from DB, capacity={capacity}…")

    tracemalloc.start()
    gc.collect()
    t0 = time.perf_counter()

    window_sketches = {a: defaultdict(lambda a=a: make_sketch(a, K, K / capacity))
                       for a in ALGOS}
    completed = {a: {} for a in ALGOS}
    emitted   = set()
    max_t     = 0
    n_events  = 0

    EMIT_EVERY = 1000   # check watermark every N events, not every event

    for t, cell in stream_events_pymysql(vehicles):
        n_events += 1
        if t > max_t:
            max_t = t

        windows = get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S)
        for ws, we in windows:
            for algo in ALGOS:
                window_sketches[algo][we].update(cell)

        # Emit completed windows every EMIT_EVERY events only
        if n_events % EMIT_EVERY == 0:
            watermark_t = max_t - WATERMARK_S
            for algo in ALGOS:
                for we in sorted(window_sketches[algo]):
                    if we <= watermark_t and (algo, we) not in emitted:
                        completed[algo][we] = window_sketches[algo].pop(we).topk(K)
                        emitted.add((algo, we))

        if n_events % 500_000 == 0:
            _, cur_mem = tracemalloc.get_traced_memory()
            print(f"[python]   {n_events:,} events  "
                  f"active_windows={len(window_sketches['ss'])}  "
                  f"mem={cur_mem/1024/1024:.1f}MB")

    for algo in ALGOS:
        for we, sk in window_sketches[algo].items():
            completed[algo][we] = sk.topk(K)

    elapsed = time.perf_counter() - t0
    _, peak_mem = tracemalloc.get_traced_memory()
    tracemalloc.stop()

    n_windows  = len(completed["exact"])
    throughput = n_events / elapsed
    print(f"[python] done: {elapsed:.1f}s  {throughput:,.0f} ev/s  "
          f"windows={n_windows:,}  peak_mem={peak_mem/1024/1024:.1f} MB")

    return {
        "completed":   completed,
        "elapsed_s":   elapsed,
        "throughput":  throughput,
        "peak_mem_mb": peak_mem / 1024 / 1024,
        "n_events":    n_events,
        "n_windows":   n_windows,
        "engine":      "python",
    }


# ── Spark engine ──────────────────────────────────────────────────────────────

def run_spark(vehicles: list, capacity: int) -> dict:
    import zipfile, tempfile, os
    print(f"\n[spark] running {len(vehicles)} vehicles, capacity={capacity}…")

    t_total_start = time.perf_counter()

    import findspark; findspark.init()
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, LongType, TimestampType,
    )

    spark = (
        SparkSession.builder.appName("bench_compare")
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python",        sys.executable)
        .config("spark.sql.catalog.doris",     "org.apache.doris.spark.catalog.DorisTableCatalog")
        .config("spark.sql.catalog.doris.doris.fenodes",    f"{DORIS_FE}:8030")
        .config("spark.sql.catalog.doris.doris.query.port", str(DORIS_MYSQL_PORT))
        .config("spark.sql.catalog.doris.doris.user",       DORIS_USER)
        .config("spark.sql.catalog.doris.doris.password",   DORIS_PASS)
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    spark.sparkContext.addPyFile("/home/stackie/DATN/common.py")

    _zip = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
    with zipfile.ZipFile(_zip.name, "w") as zf:
        for fn in os.listdir("/home/stackie/DATN/sketches"):
            if fn.endswith(".py"):
                zf.write(f"/home/stackie/DATN/sketches/{fn}", f"sketches/{fn}")
    spark.sparkContext.addPyFile(_zip.name)

    _res   = 8
    _wsize = WINDOW_SIZE_S
    _slide = SLIDE_SIZE_S

    def _h3(lat, lon):
        import h3 as _h3
        if lat is None or lon is None: return "unknown"
        return (_h3.latlng_to_cell(float(lat), float(lon), _res)
                if hasattr(_h3, "latlng_to_cell")
                else _h3.geo_to_h3(float(lat), float(lon), _res))

    def _wins(t):
        if t is None: return []
        t = int(t)
        ws_max = (t // _slide) * _slide
        return [ws + _wsize for ws in range(ws_max - _wsize + _slide, ws_max + _slide, _slide)]

    from pyspark.sql.types import ArrayType
    h3_udf   = F.udf(_h3,   StringType())
    wins_udf = F.udf(_wins,  ArrayType(LongType()))

    # Keep event_t so we can process events in time order within each window
    df = (
        spark.table("doris.stackie.gps_raw")
        .filter(F.col("event_date").between(START_DATE, END_DATE))
        .filter(F.col("vehicle").isin(vehicles))
        .withColumn("h3_cell",     h3_udf(F.col("y"), F.col("x")))
        .withColumn("window_ends", wins_udf(F.col("datetime")))
        .withColumn("window_end",  F.explode(F.col("window_ends")))
        .select(F.col("datetime").cast("long").alias("event_t"),
                "window_end", "h3_cell")
        # no .cache() — avoids materializing 36M+ rows in memory
    )

    t_proc_start = time.perf_counter()
    n_pairs = df.count()
    n_events = n_pairs // 30

    _cap = capacity
    _k   = K

    results_per_algo = {}

    for algo in ALGOS:
        _algo = algo

        def sketch_fn(pdf, _a=_algo):
            import sys, os
            sys.path.insert(0, os.getcwd())
            from stackie.sketches import make_sketch
            from datetime import datetime, timezone

            # Sort by event arrival time — simulates streaming order
            pdf = pdf.sort_values("event_t")

            sk = make_sketch(_a, _k, _k / _cap)
            for cell in pdf["h3_cell"]:
                sk.update(str(cell))

            we    = int(pdf["window_end"].iloc[0])
            we_ts = datetime.fromtimestamp(we, tz=timezone.utc).replace(tzinfo=None)
            now   = datetime.utcnow()

            rows = [{"window_end": we_ts, "algo": _a,
                     "rank": r+1, "cell_id": c, "approx_cnt": int(cnt),
                     "emit_t": now}
                    for r, (c, cnt) in enumerate(sk.topk(_k))]
            import pandas as pd
            return pd.DataFrame(rows)

        out_schema = StructType([
            StructField("window_end", TimestampType()),
            StructField("algo",       StringType()),
            StructField("rank",       IntegerType()),
            StructField("cell_id",    StringType()),
            StructField("approx_cnt", LongType()),
            StructField("emit_t",     TimestampType()),
        ])

        t_algo = time.perf_counter()
        result_df = (
            df.groupBy("window_end")          # each group = one window's events
            .applyInPandas(sketch_fn, schema=out_schema)
            # events sorted by event_t inside sketch_fn → streaming order preserved
        )
        # collect to driver for accuracy comparison
        rows = result_df.collect()
        elapsed_algo = time.perf_counter() - t_algo

        # reconstruct completed dict
        completed_algo = defaultdict(list)
        for row in rows:
            we_epoch = int(row["window_end"].replace(tzinfo=timezone.utc).timestamp()
                           if hasattr(row["window_end"], "replace")
                           else row["window_end"].timestamp())
            completed_algo[we_epoch].append((row["cell_id"], row["approx_cnt"]))

        results_per_algo[algo] = completed_algo
        print(f"[spark]   algo={algo} done in {elapsed_algo:.1f}s")

    t_proc = time.perf_counter() - t_proc_start
    t_total = time.perf_counter() - t_total_start
    n_windows = len(results_per_algo["exact"])

    spark.stop()

    return {
        "completed":      results_per_algo,
        "elapsed_s":      t_proc,
        "elapsed_total_s": t_total,
        "throughput":     n_events / t_proc,
        "peak_mem_mb":    None,   # not easily measured for Spark
        "n_events":       n_events,
        "n_windows":      n_windows,
        "engine":         "spark",
    }


# ── Report ────────────────────────────────────────────────────────────────────

def print_report(py_res: dict, sp_res: dict, capacity: int) -> None:
    from tabulate import tabulate

    py_acc = compute_accuracy(py_res["completed"], K)
    sp_acc = compute_accuracy(sp_res["completed"], K) if sp_res else None

    print(f"\n{'='*70}")
    print(f"  Benchmark: Python vs Spark   capacity={capacity}  K={K}")
    print(f"  vehicles=300  {START_DATE} → {END_DATE}")
    print(f"{'='*70}")

    # Performance
    perf_rows = []
    perf_rows.append([
        "python",
        f"{py_res['n_events']:,}",
        f"{py_res['elapsed_s']:.1f}s",
        f"{py_res['throughput']:,.0f}",
        f"{py_res['peak_mem_mb']:.1f} MB",
        f"{py_res['n_windows']:,}",
    ])
    if sp_res:
        perf_rows.append([
            "spark",
            f"{sp_res['n_events']:,}",
            f"{sp_res['elapsed_s']:.1f}s (proc) / {sp_res['elapsed_total_s']:.1f}s (total w/ JVM)",
            f"{sp_res['throughput']:,.0f}",
            "N/A",
            f"{sp_res['n_windows']:,}",
        ])
    print("\n--- Performance ---")
    print(tabulate(perf_rows,
                   headers=["engine", "events", "time", "ev/s", "peak_mem", "windows"]))

    # Accuracy
    print("\n--- Accuracy vs exact (Python path) ---")
    acc_rows = []
    for algo in ALGOS:
        if algo == "exact":
            continue
        pm = py_acc[algo]
        row = [algo,
               f"{pm['p_at_k']:.4f}",
               f"{pm['are']:.6f}",
               pm["windows"]]
        if sp_acc:
            sm = sp_acc[algo]
            row += [f"{sm['p_at_k']:.4f}", f"{sm['are']:.6f}"]
        acc_rows.append(row)

    hdrs = ["algo", "py P@K", "py ARE", "py wins"]
    if sp_acc:
        hdrs += ["sp P@K", "sp ARE"]
    print(tabulate(acc_rows, headers=hdrs))

    if sp_res:
        speedup = sp_res["throughput"] / py_res["throughput"]
        print(f"\n  Spark throughput / Python throughput = {speedup:.2f}×")
        print(f"  (Spark JVM startup overhead = {sp_res['elapsed_total_s'] - sp_res['elapsed_s']:.1f}s)")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--vehicles", type=int, default=300)
    ap.add_argument("--capacity", type=int, default=1000)
    ap.add_argument("--engine",   default="both",
                    choices=["both", "python", "spark"])
    args = ap.parse_args()

    print(f"[bench] selecting top-{args.vehicles} vehicles by GPS count…")
    vehicles = get_top_vehicles(args.vehicles)

    py_res = sp_res = None

    if args.engine in ("both", "python"):
        py_res = run_python(vehicles, args.capacity)
        gc.collect()

    if args.engine in ("both", "spark"):
        sp_res = run_spark(vehicles, args.capacity)

    print_report(py_res or {}, sp_res, args.capacity)


if __name__ == "__main__":
    main()
