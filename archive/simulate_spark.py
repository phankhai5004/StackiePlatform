"""
PySpark batch top-K simulation — no for-loop on driver.

Pipeline:
  1. Read gps_raw via Doris catalog (medium slice)
  2. Compute h3_cell via distributed UDF
  3. Explode each event into 30 (window_end, h3_cell) rows (sliding window fan-out)
  4. groupBy(window_end) → applyInPandas: apply each sketch per window in parallel
  5. Write top-K results to doris.ufms.topk_cells via catalog

Usage:
    uv run python simulate_spark.py
    uv run python simulate_spark.py --slice medium --k 10 --algo ss
    uv run python simulate_spark.py --slice medium --algo all   # run all algos
"""
import argparse
import sys
import time
from datetime import datetime, timezone

sys.path.insert(0, ".")

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    H3_RESOLUTION, SLICES, ts_to_dt,
)

ALGOS = ["exact", "ss", "mg", "cms", "lc"]


def build_spark(app_name: str):
    import findspark; findspark.init()
    from pyspark.sql import SparkSession
    return (
        SparkSession.builder
        .appName(app_name)
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.catalog.doris",
                "org.apache.doris.spark.catalog.DorisTableCatalog")
        .config("spark.sql.catalog.doris.doris.fenodes",    f"{DORIS_FE}:8030")
        .config("spark.sql.catalog.doris.doris.query.port", str(DORIS_MYSQL_PORT))
        .config("spark.sql.catalog.doris.doris.user",       DORIS_USER)
        .config("spark.sql.catalog.doris.doris.password",   DORIS_PASS)
        .config("spark.sql.shuffle.partitions", "12")
        .getOrCreate()
    )


# ── Stage 1 + 2: read + h3 + window explode ──────────────────────────────────

def build_events_df(spark, start_date, end_date, vehicle_limit):
    """Returns DataFrame(window_end LONG, h3_cell STRING)."""
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType, ArrayType, LongType

    spark.sparkContext.addPyFile("/home/stackie/DATN/common.py")

    _res   = H3_RESOLUTION
    _wsize = WINDOW_SIZE_S
    _slide = SLIDE_SIZE_S

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        return (_h3.latlng_to_cell(float(lat), float(lon), _res)
                if hasattr(_h3, "latlng_to_cell")
                else _h3.geo_to_h3(float(lat), float(lon), _res))

    def _window_ends(t):
        if t is None:
            return []
        t = int(t)
        ws_max = (t // _slide) * _slide
        ws_min = ws_max - _wsize + _slide
        return [ws + _wsize for ws in range(ws_min, ws_max + _slide, _slide)]

    h3_udf      = F.udf(_h3_cell,      StringType())
    windows_udf = F.udf(_window_ends,  ArrayType(LongType()))

    df = (
        spark.table("doris.stackie.gps_raw")
        .filter(F.col("event_date").between(start_date, end_date))
        .select("datetime", "x", "y", "vehicle")
    )

    if vehicle_limit:
        vehicles = (
            df.select("vehicle").distinct()
            .limit(vehicle_limit)
            .rdd.flatMap(lambda r: [r[0]]).collect()
        )
        df = df.filter(F.col("vehicle").isin(vehicles))

    return (
        df.withColumn("h3_cell",     h3_udf(F.col("y"), F.col("x")))
          .withColumn("window_ends", windows_udf(F.col("datetime")))
          .withColumn("window_end",  F.explode(F.col("window_ends")))
          .select("window_end", "h3_cell")   # (window_end_epoch, cell)
    )


# ── Stage 3: applyInPandas — sketch per window ────────────────────────────────

def make_sketch_fn(algo: str, k: int, run_id: str, emit_dt: str):
    """
    Returns a function suitable for applyInPandas.
    Input pandas DF: (window_end LONG, h3_cell STRING) — one row per event in window.
    Output pandas DF: (window_end STRING, engine, algo, run_id, rank, cell_id, approx_cnt, emit_t)
    """
    import pandas as pd

    def sketch_fn(pdf: pd.DataFrame) -> pd.DataFrame:
        # Import inside fn — runs on Spark workers
        import sys, os
        sys.path.insert(0, os.getcwd())
        from stackie.sketches import make_sketch

        sk = make_sketch(algo, k)
        for cell in pdf["h3_cell"]:
            sk.update(str(cell))

        topk = sk.topk(k)
        we = int(pdf["window_end"].iloc[0])

        from datetime import datetime, timezone
        we_ts    = datetime.fromtimestamp(we,          tz=timezone.utc).replace(tzinfo=None)
        emit_ts  = datetime.strptime(emit_dt, "%Y-%m-%d %H:%M:%S")

        now_ts = datetime.utcnow()
        rows = []
        for rank, (cell, cnt) in enumerate(topk, 1):
            rows.append({
                "window_end": we_ts,
                "engine":     "spark_batch",
                "algo":       algo,
                "run_id":     run_id,
                "rank":       rank,
                "cell_id":    cell,
                "approx_cnt": int(cnt),
                "emit_t":     emit_ts,
                "sink_t":     now_ts,
            })
        return pd.DataFrame(rows)

    return sketch_fn


# ── Stage 4: run one algo ─────────────────────────────────────────────────────

def run_algo(spark, events_df, algo: str, k: int, run_id: str) -> None:
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, LongType,
    )
    import zipfile, tempfile, os

    # Ship sketches/ to workers
    _zip = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
    with zipfile.ZipFile(_zip.name, "w") as zf:
        base = "/home/stackie/DATN/sketches"
        for fn in os.listdir(base):
            if fn.endswith(".py"):
                zf.write(os.path.join(base, fn), f"sketches/{fn}")
    spark.sparkContext.addPyFile(_zip.name)

    emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")

    from pyspark.sql.types import TimestampType
    output_schema = StructType([
        StructField("window_end", TimestampType()),
        StructField("engine",     StringType()),
        StructField("algo",       StringType()),
        StructField("run_id",     StringType()),
        StructField("rank",       IntegerType()),
        StructField("cell_id",    StringType()),
        StructField("approx_cnt", LongType()),
        StructField("emit_t",     TimestampType()),
        StructField("sink_t",     TimestampType()),
    ])

    sketch_fn = make_sketch_fn(algo, k, run_id, emit_dt)

    t0 = time.time()
    print(f"[spark] running algo={algo}…")

    result = (
        events_df
        .groupBy("window_end")
        .applyInPandas(sketch_fn, schema=output_schema)
    )

    # Coalesce to 2 partitions → only 2 concurrent stream loads, avoids Doris BE OOM
    result.coalesce(2).writeTo("doris.ufms.topk_cells").append()

    elapsed = time.time() - t0
    print(f"[spark] algo={algo} done in {elapsed:.1f}s")


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--slice",   choices=list(SLICES), default="medium")
    ap.add_argument("--k",       type=int, default=K)
    ap.add_argument("--algo",    default="all",
                    help="ss | mg | cms | lc | exact | all")
    ap.add_argument("--run-id",  default=None)
    args = ap.parse_args()

    start, end, vlim = SLICES[args.slice]
    run_id = args.run_id or f"spark_{args.slice}_{int(time.time())}"
    algos  = ALGOS if args.algo == "all" else [args.algo]

    print(f"[spark] slice={args.slice} ({start}→{end}) vlim={vlim} "
          f"K={args.k} algos={algos} run_id={run_id}")

    spark = build_spark(f"topk_batch_{run_id}")
    spark.sparkContext.setLogLevel("WARN")

    print("[spark] Stage 1-2: reading events + h3 + window explode…")
    t0 = time.time()
    events_df = build_events_df(spark, start, end, vlim).cache()
    n = events_df.count()
    print(f"[spark] {n:,} (window_end, h3_cell) pairs in {time.time()-t0:.1f}s "
          f"(= raw_events × 30 windows each)")

    for algo in algos:
        run_algo(spark, events_df, algo, args.k, run_id)

    spark.stop()
    print(f"[spark] all done. run_id={run_id}")
    print(f"[spark] query results:")
    print(f"  mysql -h stackie1 -P 9030 -u root -pStackie@DATN253 -e \\")
    print(f"  \"SELECT algo, COUNT(*) cnt FROM ufms.topk_cells "
          f"WHERE run_id='{run_id}' GROUP BY algo\"")


if __name__ == "__main__":
    main()
