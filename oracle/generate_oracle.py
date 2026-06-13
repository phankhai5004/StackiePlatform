"""
Oracle generator: compute exact top-K per sliding window from gps_raw
using Spark (reads from Doris, computes h3_cell, assigns windows, GROUP BY).

Output → ufms.topk_oracle via Doris Stream Load.

Usage:
    uv run python oracle/generate_oracle.py --slice medium --k 50
    uv run python oracle/generate_oracle.py --start-date 2025-06-20 --end-date 2025-06-20
"""
import argparse
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    WINDOW_SIZE_S, SLIDE_SIZE_S, H3_RESOLUTION, K,
    SLICES, get_windows,
)


def run(start_date: str, end_date: str, slice_name: str, k: int) -> None:
    import findspark
    findspark.init()

    from pyspark.sql import SparkSession, functions as F
    from pyspark.sql.types import StringType, ArrayType, StructType, StructField, LongType

    spark = (
        SparkSession.builder
        .appName("oracle_topk")
        .config("spark.pyspark.driver.python", sys.executable)
        .config("spark.pyspark.python", sys.executable)
        .config("spark.sql.catalog.doris", "org.apache.doris.spark.catalog.DorisTableCatalog")
        .config("spark.sql.catalog.doris.doris.fenodes", f"{DORIS_FE}:8030")
        .config("spark.sql.catalog.doris.doris.query.port", "9030")
        .config("spark.sql.catalog.doris.doris.user", DORIS_USER)
        .config("spark.sql.catalog.doris.doris.password", DORIS_PASS)
        .config("spark.sql.shuffle.partitions", "48")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    # Ship common.py and sketches/ so workers can import them
    spark.sparkContext.addPyFile("/home/stackie/DATN/common.py")
    import zipfile, tempfile, os
    _zip = tempfile.NamedTemporaryFile(suffix=".zip", delete=False)
    with zipfile.ZipFile(_zip.name, "w") as zf:
        base = "/home/stackie/DATN/sketches"
        for fn in os.listdir(base):
            if fn.endswith(".py"):
                zf.write(os.path.join(base, fn), f"sketches/{fn}")
    spark.sparkContext.addPyFile(_zip.name)

    # Self-contained UDFs: import h3 inline so workers don't need common on sys.path
    _res = H3_RESOLUTION

    def _h3_cell(lat, lon):
        import h3 as _h3
        if lat is None or lon is None:
            return "unknown"
        if hasattr(_h3, "latlng_to_cell"):
            return _h3.latlng_to_cell(float(lat), float(lon), _res)
        return _h3.geo_to_h3(float(lat), float(lon), _res)

    h3_udf = F.udf(_h3_cell, StringType())

    _wsize, _slide = WINDOW_SIZE_S, SLIDE_SIZE_S

    def _window_ends(t):
        if t is None:
            return []
        t = int(t)
        slide = _slide
        ws_max = (t // slide) * slide
        ws_min = ws_max - _wsize + slide
        return [ws + _wsize for ws in range(ws_min, ws_max + slide, slide)]

    window_ends_udf = F.udf(_window_ends, ArrayType(LongType()))

    print(f"[oracle] reading gps_raw {start_date} → {end_date}")
    raw = (
        spark.table("doris.stackie.gps_raw")
        .filter(F.col("event_date").between(start_date, end_date))
        .select("datetime", "x", "y")
        .withColumn("h3_cell", h3_udf(F.col("y"), F.col("x")))
        .withColumn("window_ends", window_ends_udf(F.col("datetime")))
        .withColumn("window_end", F.explode(F.col("window_ends")))
        .drop("window_ends", "x", "y", "datetime")
    )

    print("[oracle] computing counts per (window_end, h3_cell)")
    counts = raw.groupBy("window_end", "h3_cell").count()

    from pyspark.sql.window import Window
    rank_win = Window.partitionBy("window_end").orderBy(F.desc("count"))
    ranked = (
        counts
        .withColumn("rank", F.rank().over(rank_win))
        .filter(F.col("rank") <= k)
        .orderBy("window_end", "rank")
    )

    print(f"[oracle] writing top-{k} per window to ufms.topk_oracle")

    # Add literal columns and write via Doris catalog
    from pyspark.sql.types import StringType as ST, LongType as LT, IntegerType as IT
    output = (
        ranked
        .withColumn("window_end", F.to_timestamp(F.col("window_end")))
        .withColumn("slice",      F.lit(slice_name))
        .withColumn("rank",       F.col("rank").cast(IT()))
        .withColumn("exact_cnt",  F.col("count").cast(LT()))
        .withColumnRenamed("h3_cell", "cell_id")
        .select("window_end", "slice", "rank", "cell_id", "exact_cnt")
    )
    output.writeTo("doris.ufms.topk_oracle").append()

    print("[oracle] done")
    spark.stop()


def main():
    ap = argparse.ArgumentParser(description="Compute top-K oracle from gps_raw")
    group = ap.add_mutually_exclusive_group()
    group.add_argument("--slice", choices=list(SLICES), default="medium")
    group.add_argument("--start-date", metavar="YYYY-MM-DD")
    ap.add_argument("--end-date", metavar="YYYY-MM-DD")
    ap.add_argument("--k", type=int, default=K)
    args = ap.parse_args()

    if args.start_date:
        if not args.end_date:
            ap.error("--end-date required with --start-date")
        start, end, slice_name = args.start_date, args.end_date, "custom"
    else:
        start, end, _ = SLICES[args.slice]
        slice_name = args.slice

    run(start, end, slice_name, args.k)


if __name__ == "__main__":
    main()
