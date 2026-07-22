"""Optimized GPS-to-GTFS pipeline.

Differences from main.py:
  - Imports from hmm (vectorized map_to_nearest_stop + viterbi + metrics)
  - 8g driver memory, local[*] cores, 16 shuffle partitions
  - Explicit repartition before Stage 2 to reduce task-count overhead
  - KryoSerializer for lower Arrow round-trip cost

Run:
    DORIS_FENODES=172.20.0.2:8030 SPARK_DRIVER_MEMORY=8g \
        conda run -n capstone python3 etl/gps_to_gtfs/optimized/main.py
"""

import os
import sys
import time
from datetime import datetime as _datetime

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
try:
    from metrics_utils import emit_pipeline_run, doris_query as _metrics_query
    _METRICS_OK = True
except Exception:
    _METRICS_OK = False

# =====================================================================
DORIS_FENODES  = os.getenv("DORIS_FENODES",  "172.20.0.2:8030")
DORIS_USER     = os.getenv("DORIS_USER",     "root")
DORIS_PASSWORD = os.getenv("DORIS_PASSWORD", "")
DORIS_DB       = os.getenv("DORIS_DB",       "gtfs")


def _log(msg):
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def write_to_doris(df, table):
    _log(f"Writing → {DORIS_DB}.{table} ...")
    t0 = time.time()
    (
        df.coalesce(1)
          .write
          .format("doris")
          .option("doris.fenodes",          DORIS_FENODES)
          .option("doris.table.identifier", f"{DORIS_DB}.{table}")
          .option("doris.user",             DORIS_USER)
          .option("doris.password",         DORIS_PASSWORD)
          .option("doris.sink.batch.size",  "100000")
          .option("doris.sink.max-retries", "3")
          .mode("append")
          .save()
    )
    _log(f"  {DORIS_DB}.{table} done ({time.time() - t0:.1f}s)")


from data_loading import (
    clean_gps_spark,
    load_bus_route_data,
    load_gps_doris,
    load_table_doris,
)
from trip_extraction import TRAJECTORY_SCHEMA, make_trip_extractor
from hmm import STOP_TIMES_SCHEMA, make_trip_processor

# =====================================================================
week_inx = 14

_routes_env  = os.getenv("VALID_ROUTES")
valid_routes = [int(r) for r in _routes_env.split(",")] if _routes_env else [57, 84, 151, 61, 41, 141, 99, 29, 102]

_date_start = os.getenv("DATE_START", "2025-04-01")
_date_end   = os.getenv("DATE_END",   "2025-04-01")
date_list = (
    pd.date_range(start=_date_start, end=_date_end)
    .strftime("%Y-%m-%d")
    .tolist()
)

route_id_hpc = {
    "57":  "1091",
    "84":  "1149",
    "151": "1032",
    "61":  "1099",
    "41":  "1079",
    "141": "1026",
    "99":  "1159",
    "29":  "1070",
    "102": "1012",
}

# =====================================================================

def main():
    t_start     = time.time()
    _started_at = _datetime.utcnow()
    _log("=== gps-to-gtfs-fast pipeline starting ===")
    _log(f"Routes: {valid_routes}")
    _log(f"Dates:  {date_list}")
    _log(f"Doris:  {DORIS_FENODES}")

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

    _DORIS_JAR = os.getenv(
        "DORIS_CONNECTOR_JAR",
        "/home/quan-phan/miniconda3/envs/capstone/lib/python3.10/site-packages/pyspark/jars/spark-doris-connector-spark-3.5-25.0.0.jar",
    )
    _builder = (
        SparkSession.builder
        .appName("gps-to-gtfs-fast")
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.jars",                           _DORIS_JAR)
        .config("spark.driver.memory",                  os.getenv("SPARK_DRIVER_MEMORY", "8g"))
        .config("spark.driver.cores",                   os.getenv("SPARK_DRIVER_CORES", "8"))
        .config("spark.executor.memory",                os.getenv("SPARK_EXECUTOR_MEMORY", "3g"))
        .config("spark.executor.cores",                 os.getenv("SPARK_EXECUTOR_CORES", "4"))
        # In this cluster, the driver's hostname resolves to a loopback address
        # locally, which leaves the RPC server bound to loopback despite
        # advertising the external IP -- executors on other nodes then get
        # "Connection refused". Explicitly setting host/bindAddress fixes it.
        # Standalone executors also don't reliably honor PYSPARK_PYTHON /
        # spark.executorEnv.PYSPARK_PYTHON for the daemon subprocess in this
        # setup (falls back to system python3), so the actual fix is having
        # the needed packages installed system-wide on every worker node.
        .config("spark.executorEnv.PYSPARK_PYTHON",      sys.executable)
        .config("spark.sql.shuffle.partitions",         "16")
        .config("spark.memory.fraction",                "0.8")
        .config("spark.memory.storageFraction",         "0.3")
        .config("spark.serializer",
                "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.adaptive.enabled",           "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.pyspark.python",        sys.executable)
        .config("spark.pyspark.driver.python", sys.executable)
    )
    _driver_host = os.getenv("SPARK_DRIVER_HOST")
    if _driver_host:
        _builder = (
            _builder
            .config("spark.driver.host", _driver_host)
            .config("spark.driver.bindAddress", _driver_host)
        )
    _cores_max = os.getenv("SPARK_CORES_MAX")
    if _cores_max:
        # App-wide total-core cap (distinct from per-executor spark.executor.cores) --
        # lets the total cores granted across all executors land on a value that
        # doesn't divide evenly by the per-executor size (e.g. 8 total across 3
        # workers at 3 cores each).
        _builder = _builder.config("spark.cores.max", _cores_max)
    spark = _builder.getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    _ETL_DIR = os.path.dirname(os.path.abspath(__file__))
    for _mod in ["utils.py", "gps_mapping.py", "trip_extraction.py", "hmm.py"]:
        sc.addPyFile(os.path.join(_ETL_DIR, _mod))

    _log("Spark session ready")

    # ------------------------------------------------------------------
    _log("Loading route geometry ...")
    route_geometry = {}
    for route in valid_routes:
        route_geometry[route] = load_bus_route_data(route)
    bc_route_geometry = sc.broadcast(route_geometry)
    _log(f"  {len(valid_routes)} routes broadcast")

    # ------------------------------------------------------------------
    _log("Loading reference tables from Doris ...")
    _args = (DORIS_FENODES, DORIS_USER, DORIS_PASSWORD, DORIS_DB)

    route_vehicle_sdf = (
        load_table_doris(spark, "route_vehicle", *_args)
        .select(
            F.col("vehicle").cast("string"),
            F.col("route_no").cast("int").alias("routeNo"),
        )
        .drop_duplicates()
    )

    drivers_sdf = (
        load_table_doris(spark, "drivers", *_args)
        .select(
            F.col("driver_id"),
            F.regexp_replace(
                F.trim(F.col("driver_license_number").cast("string")),
                r"\.0$", ""
            ).alias("driver_license_number"),
        )
    )

    vehicles_sdf = (
        load_table_doris(spark, "vehicles", *_args)
        .select(
            F.col("vehicle_id"),
            F.col("vehicle_number").cast("string"),
        )
    )
    _log("  route_vehicle / drivers / vehicles loaded (lazy)")

    # ------------------------------------------------------------------
    _log("Loading raw GPS from Doris ...")
    gps_raw_sdf = load_gps_doris(spark, date_list, *_args)
    gps_raw_sdf = gps_raw_sdf.join(route_vehicle_sdf, on="vehicle", how="inner")

    original_count_sdf = (
        gps_raw_sdf
        .groupBy("routeNo", "vehicle", "date")
        .agg(F.count("*").alias("original_records"))
    )

    gps_sdf   = clean_gps_spark(gps_raw_sdf)
    gps_sdf   = gps_sdf.cache()
    gps_count = gps_sdf.count()
    _log(f"  GPS after cleaning & route filter: {gps_count:,} records")

    # ------------------------------------------------------------------
    _log("STAGE 1: Trip extraction ...")
    t1 = time.time()

    trip_extractor = make_trip_extractor(bc_route_geometry)
    trajectory_sdf = gps_sdf.groupBy("routeNo", "vehicle", "date").applyInPandas(
        trip_extractor, schema=TRAJECTORY_SCHEMA
    )

    route_id_map_sdf = spark.createDataFrame(
        pd.DataFrame(list(route_id_hpc.items()), columns=["routeNo_str", "route_id"])
    ).withColumn("routeNo", F.col("routeNo_str").cast("int")).drop("routeNo_str")

    trajectory_sdf = trajectory_sdf.join(route_id_map_sdf, on="routeNo", how="left")

    w_rank = (
        Window.partitionBy("route_id", "date")
              .orderBy("vehicle", "trip_by_vehicle")
    )
    trajectory_sdf = (
        trajectory_sdf
        .withColumn("_seq", F.dense_rank().over(w_rank))
        .withColumn(
            "trip_id",
            F.concat_ws(
                "-",
                F.col("route_id"),
                F.date_format(F.to_date("date", "yyyy-MM-dd"), "yyMMdd"),
                F.lpad(F.col("_seq").cast("string"), 3, "0"),
            ),
        )
        .drop("_seq")
    )

    trajectory_sdf = trajectory_sdf.cache()
    trip_count     = trajectory_sdf.select("trip_id").distinct().count()
    stage1_sec     = time.time() - t1
    _log(f"  Stage 1 done in {stage1_sec:.1f}s — {trip_count} unique trips")

    # ------------------------------------------------------------------
    _log("STAGE 2: GPS mapping + HMM Viterbi (vectorized) ...")
    _log(f"  Running {trip_count} trips across 8 cores")
    t2 = time.time()

    # Repartition so each core gets roughly equal batches of trips
    n_partitions   = min(trip_count, 64)
    trajectory_sdf = trajectory_sdf.repartition(n_partitions, "trip_id")

    trip_processor = make_trip_processor(bc_route_geometry, route_id_hpc)
    stop_times_sdf = trajectory_sdf.groupBy("trip_id").applyInPandas(
        trip_processor, schema=STOP_TIMES_SCHEMA
    )

    # Defensive guard: a NaN/inf DOUBLE crashes the Doris write (INT cast
    # overflow) -- drop any such rows rather than let one bad stop-time take
    # down the whole batch write. The root cause (a phantom trajectory point
    # with missing lat/lng) is fixed upstream in gps_mapping.py; this is a
    # belt-and-suspenders check in case of other edge cases.
    _time_cols = ["arrival_time", "dwell_time", "departure_time"]
    _finite_cond = None
    for _c in _time_cols:
        _cond = F.col(_c).isNotNull() & ~F.isnan(F.col(_c))
        _finite_cond = _cond if _finite_cond is None else (_finite_cond & _cond)
    stop_times_sdf = stop_times_sdf.withColumn("_finite", _finite_cond)

    stop_times_sdf   = stop_times_sdf.cache()
    stop_times_count = stop_times_sdf.filter(F.col("_finite")).count()
    _n_bad           = stop_times_sdf.filter(~F.col("_finite")).count()
    if _n_bad:
        _log(f"  WARNING: dropping {_n_bad} stop_times row(s) with non-finite arrival/dwell/departure time")
    stop_times_sdf = stop_times_sdf.filter(F.col("_finite")).drop("_finite")

    stage2_sec = time.time() - t2
    _log(f"  Stage 2 done in {stage2_sec:.1f}s — {stop_times_count:,} stop-time records")

    # ------------------------------------------------------------------
    _log("Building trips summary ...")
    trips_sdf = (
        stop_times_sdf
        .groupBy("trip_id", "route_id", "direction", "vehicle", "driver", "date")
        .agg(
            F.min("departure_time").alias("start_time"),
            F.max("arrival_time").alias("end_time"),
        )
        .withColumn("travel_time", F.col("end_time") - F.col("start_time"))
    )

    trips_sdf = trips_sdf.withColumn(
        "_license",
        F.trim(F.split(F.col("driver"), ";").getItem(0)),
    )
    trips_sdf = (
        trips_sdf
        .join(
            drivers_sdf.withColumnRenamed("driver_license_number", "_license"),
            on="_license", how="left",
        )
        .drop("_license", "driver")
        .join(
            vehicles_sdf.withColumnRenamed("vehicle_number", "vehicle"),
            on="vehicle", how="left",
        )
        .drop("vehicle")
    )

    final_trip_cols = [
        "trip_id", "route_id", "direction",
        "start_time", "end_time", "travel_time",
        "date", "driver_id", "vehicle_id",
    ]
    # route_id / date are STRING on the driver but INT / DATE in this Doris
    # schema; the Doris writer requires an explicit (not implicit) cast to match.
    trips_sdf = (
        trips_sdf
        .withColumn("route_id", F.col("route_id").cast("int"))
        .withColumn("date", F.to_date("date"))
        .select(final_trip_cols)
    )

    final_stop_cols = [
        "trip_id", "station_id",
        "arrival_time", "dwell_time", "departure_time", "order",
    ]
    stop_times_out_sdf = (
        stop_times_sdf
        .withColumn("station_id", F.col("station_id").cast("int"))
        .select(final_stop_cols)
    )

    # ------------------------------------------------------------------
    _log("Building CCDR / CTS scoring tables ...")
    after_clean_sdf = (
        gps_sdf
        .groupBy("routeNo", "vehicle", "date")
        .agg(F.count("*").alias("after_cleaning_records"))
        .join(route_id_map_sdf, on="routeNo", how="left")
        .withColumn("route_no", F.col("routeNo").cast("string"))
        .select("route_id", "route_no", "date", "vehicle", "after_cleaning_records")
    )

    in_trip_count_sdf = (
        trajectory_sdf
        .groupBy("route_id", "vehicle", "date")
        .agg(F.count("*").alias("in_trip_records"))
    )

    orig_resolved_sdf = (
        original_count_sdf
        .join(route_id_map_sdf, on="routeNo", how="left")
        .select("route_id", "vehicle", "date", "original_records")
    )

    ccdr_sdf = (
        after_clean_sdf
        .join(orig_resolved_sdf, on=["route_id", "vehicle", "date"], how="left")
        .join(in_trip_count_sdf.select("route_id", "vehicle", "date", "in_trip_records"),
              on=["route_id", "vehicle", "date"], how="left")
        .withColumn(
            "invalid_trip_records",
            F.col("after_cleaning_records") - F.coalesce(F.col("in_trip_records"), F.lit(0)),
        )
    )

    cts_sdf = (
        trajectory_sdf
        .groupBy("route_id", "vehicle", "date")
        .agg(
            F.countDistinct("trip_by_vehicle").alias("valid_extracted_trips"),
            F.first("total_segmented_rows").alias("total_segmented_trips"),
            F.first("group_segmented").alias("group_segmented_trips"),
        )
        .join(route_id_map_sdf, on="route_id", how="left")
        .withColumn("route_no", F.col("routeNo").cast("string"))
    )

    # ------------------------------------------------------------------
    _run_date         = date_list[0] if len(date_list) == 1 else _date_start
    _prev_trips_count = 0
    if _METRICS_OK:
        try:
            _prev_trips_count = int(
                _metrics_query(f"SELECT COUNT(*) FROM trips WHERE `date` = '{_run_date}'"
                               )[0][0])
        except Exception:
            pass

    try:
        _ccdr_row = ccdr_sdf.select(
            F.avg(
                F.col("after_cleaning_records").cast("double") /
                F.col("original_records").cast("double")
            ).alias("avg_cov")
        ).collect()
        ccdr_avg_coverage = float(_ccdr_row[0]["avg_cov"]) if _ccdr_row[0]["avg_cov"] else None
    except Exception:
        ccdr_avg_coverage = None

    try:
        _cts_row = cts_sdf.agg(
            F.avg("group_segmented_trips").alias("avg_seg"),
            F.avg("valid_extracted_trips").alias("avg_ext"),
        ).collect()
        cts_avg_segmented = float(_cts_row[0]["avg_seg"]) if _cts_row[0]["avg_seg"] else None
        cts_avg_extracted = float(_cts_row[0]["avg_ext"]) if _cts_row[0]["avg_ext"] else None
    except Exception:
        cts_avg_segmented = None
        cts_avg_extracted = None

    # ------------------------------------------------------------------
    _log("Writing outputs to Doris ...")
    write_to_doris(stop_times_out_sdf, "stop_times")
    write_to_doris(trips_sdf,          "trips")

    ccdr_final = ccdr_sdf.select(
        "route_id", "date", "vehicle",
        "original_records", "route_no",
        "after_cleaning_records", "invalid_trip_records",
    )
    cts_final = cts_sdf.select(
        "route_id", "date", "vehicle",
        "route_no", "total_segmented_trips",
        "group_segmented_trips", "valid_extracted_trips",
    )
    write_to_doris(ccdr_final, "ccdr")
    write_to_doris(cts_final,  "cts")

    elapsed = time.time() - t_start
    _log(f"=== Pipeline complete in {elapsed / 60:.1f} min ===")
    _log(f"    stop_times: {stop_times_count:,} rows")
    _log(f"    trips:      {trip_count} rows")

    if _METRICS_OK:
        try:
            _post_trips_count = int(
                _metrics_query(f"SELECT COUNT(*) FROM trips WHERE `date` = '{_run_date}'"
                               )[0][0])
            _idempotency_ok = (_prev_trips_count == 0 or _post_trips_count == _prev_trips_count)
        except Exception:
            _post_trips_count = None
            _idempotency_ok   = None

        _rows_per_sec = gps_count / elapsed if elapsed > 0 else None
        _survival     = (stop_times_count / gps_count) if gps_count > 0 else None
        _run_id = f"gps_to_gtfs_fast_{_run_date}_{_started_at.strftime('%Y%m%d_%H%M%S')}"
        try:
            emit_pipeline_run({
                "run_id":               _run_id,
                "pipeline":             os.getenv("PIPELINE_LABEL", "gps_to_gtfs_fast"),
                "run_date":             _run_date,
                "started_at":           _started_at.strftime("%Y-%m-%d %H:%M:%S"),
                "finished_at":          _datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                "duration_sec":         round(elapsed, 1),
                "status":               "success",
                "gps_rows_in":          gps_count,
                "trips_out":            trip_count,
                "stop_times_out":       stop_times_count,
                "rows_per_sec":         round(_rows_per_sec, 1) if _rows_per_sec else None,
                "record_survival_rate": round(_survival, 4) if _survival else None,
                "stage1_sec":           round(stage1_sec, 1),
                "stage2_sec":           round(stage2_sec, 1),
                "ccdr_avg_coverage":    round(ccdr_avg_coverage, 4) if ccdr_avg_coverage else None,
                "cts_avg_segmented":    round(cts_avg_segmented, 2) if cts_avg_segmented else None,
                "cts_avg_extracted":    round(cts_avg_extracted, 2) if cts_avg_extracted else None,
                "idempotency_ok":       _idempotency_ok,
                "prev_trips_count":     _prev_trips_count,
            })
            _log(f"Metrics emitted → pipeline_runs (run_id={_run_id})")
        except Exception as _e:
            _log(f"WARNING: metrics emit failed: {_e}")

    spark.stop()


if __name__ == "__main__":
    main()
