import operator
import functools
import os
import sys
import time
import traceback
from datetime import date as _date, datetime as _datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
try:
    from metrics_utils import emit_pipeline_run, doris_query as _metrics_query
    _METRICS_OK = True
except Exception:
    _METRICS_OK = False

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

DORIS_FENODES  = os.getenv("DORIS_FENODES",  "doris-fe:8030")
DORIS_USER     = os.getenv("DORIS_USER",     "root")
DORIS_PASSWORD = os.getenv("DORIS_PASSWORD", "")
DORIS_DB       = os.getenv("DORIS_DB",       "gtfs")
SPARK_MASTER   = os.getenv("SPARK_MASTER",   "local[*]")
ON_TIME_SEC    = 300

# ETL_DATE lets you override "today" for backfills; defaults to actual today.
TODAY     = os.getenv("ETL_DATE", _date.today().isoformat())
YESTERDAY = (_date.fromisoformat(TODAY) - timedelta(days=1)).isoformat()


def log(msg):
    print(f"[{time.strftime('%H:%M:%S')}] {msg}", flush=True)


def read_doris(spark, table):
    return (
        spark.read
             .format("doris")
             .option("doris.fenodes",          DORIS_FENODES)
             .option("doris.table.identifier", f"{DORIS_DB}.{table}")
             .option("doris.user",             DORIS_USER)
             .option("doris.password",         DORIS_PASSWORD)
             .load()
    )


def write_doris(df, table):
    log(f"Writing → {DORIS_DB}.{table} ...")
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
    log(f"  {table} done ({time.time() - t0:.1f}s)")


# ── SCD Type 2 helper ──────────────────────────────────────────────────────────

def _scd2(source_sdf, existing_sdf, natural_key, tracked_cols, key_col):
    """Apply SCD Type 2 logic between a new source snapshot and an existing dim table.

    source_sdf   : new GTFS values — must contain natural_key + tracked_cols columns;
                   may also carry extra business columns (e.g. company_key).
    existing_sdf : full dim table read from Doris; must have key_col, natural_key,
                   tracked_cols, valid_from, valid_to, is_current.
    natural_key  : list of column names that uniquely identify an entity.
    tracked_cols : columns whose change triggers a new SCD2 version.
    key_col      : surrogate key column in the dim table.

    Returns (delta_sdf, current_sdf):
        delta_sdf  — rows to write to Doris: expired rows + new current rows.
        current_sdf — full active snapshot for this run (used for fact-table joins).
    """
    today_d     = F.lit(TODAY).cast("date")
    yesterday_d = F.lit(YESTERDAY).cast("date")

    # NULL is_current (rows loaded before SCD2 was applied) treated as current.
    existing_current = existing_sdf.filter(
        F.col("is_current").isNull() | (F.col("is_current") == True)
    )

    # Extra columns: carried on new rows, preserved from existing on expired rows.
    carry_cols = [c for c in source_sdf.columns if c not in natural_key + tracked_cols]

    # Identify which carry cols are actually present in the existing dim
    existing_col_set = set(existing_sdf.columns)
    carry_in_existing = [c for c in carry_cols if c in existing_col_set]
    carry_new_only    = [c for c in carry_cols if c not in existing_col_set]

    # Alias existing columns to avoid ambiguity after full-outer join
    c_select = (
        [F.col(key_col).alias(f"_c_{key_col}"),
         F.col("valid_from").alias("_c_valid_from")]
        + [F.col(k).alias(f"_c_{k}") for k in natural_key]
        + [F.col(t).alias(f"_c_{t}") for t in tracked_cols]
        + [F.col(e).alias(f"_c_{e}") for e in carry_in_existing]
    )
    s = source_sdf.alias("_s")
    c = existing_current.select(c_select).alias("_c")

    join_cond  = [F.col(f"_s.{k}") == F.col(f"_c._c_{k}") for k in natural_key]
    merged     = s.join(c, join_cond, "full_outer")

    is_new     = F.col(f"_c._c_{key_col}").isNull()
    is_deleted = F.col(f"_s.{natural_key[0]}").isNull()
    change_parts = [
        ~F.col(f"_s.{t}").eqNullSafe(F.col(f"_c._c_{t}")) for t in tracked_cols
    ]
    is_changed = ~is_new & ~is_deleted & functools.reduce(operator.or_, change_parts)

    # Max existing key — new keys start from here + 1
    max_key_row = existing_sdf.agg(F.max(F.col(key_col))).collect()[0][0]
    max_key_int = int(max_key_row) if max_key_row is not None else 0

    # ── Expired rows (changed or deleted entities) ─────────────────────────
    expired = (
        merged.filter(is_changed | is_deleted)
        .select(
            F.col(f"_c._c_{key_col}").cast("long").alias(key_col),
            *[F.col(f"_c._c_{k}").alias(k) for k in natural_key],
            *[F.col(f"_c._c_{t}").alias(t) for t in tracked_cols],
            *[F.col(f"_c._c_{e}").alias(e) for e in carry_in_existing],
            *[F.lit(None).alias(e) for e in carry_new_only],
            F.col("_c._c_valid_from").alias("valid_from"),
            yesterday_d.alias("valid_to"),
            F.lit(False).alias("is_current"),
        )
    )

    # ── New current rows (newly seen or changed entities) ─────────────────
    w_new = Window.orderBy(*[F.col(f"_s.{k}") for k in natural_key])
    new_current = (
        merged.filter(is_new | is_changed)
        .withColumn("_rn", F.row_number().over(w_new))
        .select(
            (F.lit(max_key_int) + F.col("_rn")).cast("long").alias(key_col),
            *[F.col(f"_s.{k}").alias(k) for k in natural_key],
            *[F.col(f"_s.{t}").alias(t) for t in tracked_cols],
            *[F.col(f"_s.{e}").alias(e) for e in carry_cols],
            today_d.alias("valid_from"),
            F.lit(None).cast("date").alias("valid_to"),
            F.lit(True).alias("is_current"),
        )
        .drop("_rn")
    )

    # ── Unchanged current rows (kept for in-memory fact joins only) ────────
    unchanged_current = (
        merged.filter(~is_new & ~is_deleted & ~is_changed)
        .select(
            F.col(f"_c._c_{key_col}").cast("long").alias(key_col),
            *[F.col(f"_s.{k}").alias(k) for k in natural_key],
            *[F.col(f"_s.{t}").alias(t) for t in tracked_cols],
            *[F.col(f"_s.{e}").alias(e) for e in carry_cols],
            F.col("_c._c_valid_from").alias("valid_from"),
            F.lit(None).cast("date").alias("valid_to"),
            F.lit(True).alias("is_current"),
        )
    )

    delta   = expired.unionByName(new_current,   allowMissingColumns=True)
    current = unchanged_current.unionByName(new_current, allowMissingColumns=True)

    n_expired  = delta.filter(F.col("is_current") == False).count()
    n_new      = delta.filter(F.col("is_current") == True).count()
    n_unchanged = current.count() - n_new
    log(f"  SCD2 [{key_col}]: {n_unchanged} unchanged, {n_new} new/updated, {n_expired} expired")

    return delta, current, {"new": n_new, "expired": n_expired}


# ── Main ───────────────────────────────────────────────────────────────────────

def main():
    t_wall_start  = time.time()
    _started_at   = _datetime.utcnow()
    _scd2_new     = 0
    _scd2_expired = 0

    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    _DORIS_JAR = os.getenv(
        "DORIS_CONNECTOR_JAR",
        "/home/quan-phan/miniconda3/envs/capstone/lib/python3.10/site-packages/pyspark/jars/spark-doris-connector-spark-3.5-25.0.0.jar",
    )
    _builder = (SparkSession.builder
        .appName("GTFS_to_StarSchema_Doris")
        .master(SPARK_MASTER)
        .config("spark.jars", _DORIS_JAR)
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "2g"))
        .config("spark.executor.memory", os.getenv("SPARK_EXECUTOR_MEMORY", "3g"))
        .config("spark.executor.cores", os.getenv("SPARK_EXECUTOR_CORES", "4"))
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.pyspark.python", sys.executable)
        .config("spark.pyspark.driver.python", sys.executable))

    _driver_host = os.getenv("SPARK_DRIVER_HOST")
    if _driver_host:
        _builder = (_builder
            .config("spark.driver.host", _driver_host)
            .config("spark.driver.bindAddress", _driver_host))

    _cores_max = os.getenv("SPARK_CORES_MAX")
    if _cores_max:
        # App-wide total-core cap (distinct from per-executor spark.executor.cores) --
        # lets the total cores granted across all executors land on a value that
        # doesn't divide evenly by the per-executor size (e.g. 8 total across 3
        # workers at 3 cores each).
        _builder = _builder.config("spark.cores.max", _cores_max)

    spark = _builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    log(f"Spark session created  (ETL_DATE={TODAY})")

    # ── Load source tables ─────────────────────────────────────────────────
    routes_raw       = read_doris(spark, "routes")
    stations_raw     = read_doris(spark, "stations")
    trips_raw        = read_doris(spark, "trips")
    stop_times_raw   = read_doris(spark, "stop_times")
    schedules_raw    = read_doris(spark, "schedules")
    vehicles_raw     = read_doris(spark, "vehicles")
    drivers_raw      = read_doris(spark, "drivers")
    companies_raw    = read_doris(spark, "companies")
    route_vehicle_raw = read_doris(spark, "route_vehicle")
    log("Source tables loaded (lazy)")

    # ── dim_company  (SCD1 — companies are stable; just upsert) ───────────
    # Use company_id as the surrogate key directly (stable, small integers).
    dim_company_src = (companies_raw
        .select(
            F.col("company_id").cast("long").alias("company_key"),
            F.col("company_id").cast("int"),
            F.col("company_name")))
    dim_company_src.cache().count()
    write_doris(dim_company_src, "dim_company")
    dim_company = dim_company_src
    log("dim_company done")

    # ── dim_route  (SCD2) ──────────────────────────────────────────────────
    dim_route_src = (routes_raw
        .join(
            dim_company.select(
                F.col("company_key"),
                F.col("company_id").alias("_cmp_id")),
            routes_raw.company_id.cast("int") == F.col("_cmp_id"), "left")
        .select(
            F.col("route_id").cast("int").alias("route_id"),
            F.col("route_no"),
            F.col("route_name"),
            F.col("type").alias("route_type"),
            (F.col("distance") / 1000.0).alias("distance_km"),
            F.col("company_key")))

    existing_dim_route = read_doris(spark, "dim_route")
    dim_route_delta, dim_route, _s = _scd2(
        dim_route_src, existing_dim_route,
        natural_key  = ["route_id"],
        tracked_cols = ["route_no", "route_name", "route_type", "distance_km", "company_key"],
        key_col      = "route_key")
    _scd2_new += _s["new"]; _scd2_expired += _s["expired"]
    write_doris(dim_route_delta, "dim_route")
    log("dim_route done")

    # ── dim_driver  (SCD2) ─────────────────────────────────────────────────
    # company_key is not tracked (it's derived and noisy); carried as-is.
    dim_driver_src = (drivers_raw
        .select(
            F.col("driver_id"),
            F.col("driver_name"),
            F.regexp_replace(
                F.trim(F.col("driver_license_number").cast("string")), r"\.0$", ""
            ).alias("driver_license"),
            F.lit(None).cast("long").alias("company_key")))

    existing_dim_driver = read_doris(spark, "dim_driver")
    dim_driver_delta, dim_driver, _s = _scd2(
        dim_driver_src, existing_dim_driver,
        natural_key  = ["driver_id"],
        tracked_cols = ["driver_name", "driver_license"],
        key_col      = "driver_key")
    _scd2_new += _s["new"]; _scd2_expired += _s["expired"]
    write_doris(dim_driver_delta, "dim_driver")
    log("dim_driver done")

    # ── dim_vehicle  (SCD2) ────────────────────────────────────────────────
    # Derive company from route_vehicle → routes → dim_company.
    # Joined via route_no, not route_id: route_vehicle.route_id in this deployment
    # uses an unrelated legacy numbering scheme (does not match routes.route_id),
    # while route_no is consistent between the two tables.
    veh_company = (route_vehicle_raw
        .select(
            F.col("vehicle").alias("_v"),
            F.col("route_no").cast("string").alias("_rv_route_no"))
        .dropDuplicates(["_v"])
        .join(
            routes_raw.select(
                F.col("route_no").alias("_r_no"),
                F.col("company_id").alias("_r_cid")),
            F.col("_rv_route_no") == F.col("_r_no"), "left")
        .join(
            dim_company.select(
                F.col("company_key").alias("_vc_key"),
                F.col("company_id").alias("_vc_cid")),
            F.col("_r_cid").cast("int") == F.col("_vc_cid"), "left")
        .select(
            F.col("_v").alias("vehicle_number"),
            F.col("_vc_key").alias("company_key")))

    dim_vehicle_src = (vehicles_raw
        .join(veh_company, "vehicle_number", "left")
        .select(
            F.col("vehicle_id"),
            F.col("vehicle_number"),
            F.col("company_key").cast("long")))

    existing_dim_vehicle = read_doris(spark, "dim_vehicle")
    dim_vehicle_delta, dim_vehicle, _s = _scd2(
        dim_vehicle_src, existing_dim_vehicle,
        natural_key  = ["vehicle_id"],
        tracked_cols = ["vehicle_number"],
        key_col      = "vehicle_key")
    _scd2_new += _s["new"]; _scd2_expired += _s["expired"]
    write_doris(dim_vehicle_delta, "dim_vehicle")
    log("dim_vehicle done")

    # ── dim_station  (SCD2) ────────────────────────────────────────────────
    dim_station_src = (stations_raw
        .select(
            F.col("station_id"),
            F.col("code").alias("station_code"),
            F.col("station_name"),
            F.col("zone"),
            F.col("address"),
            F.col("lat").cast("double"),
            F.col("lng").cast("double")))

    existing_dim_station = read_doris(spark, "dim_station")
    dim_station_delta, dim_station, _s = _scd2(
        dim_station_src, existing_dim_station,
        natural_key  = ["station_id"],
        tracked_cols = ["station_code", "station_name", "zone", "address", "lat", "lng"],
        key_col      = "station_key")
    _scd2_new += _s["new"]; _scd2_expired += _s["expired"]
    write_doris(dim_station_delta, "dim_station")
    log("dim_station done")

    # ── dim_date  (derived from trip dates — idempotent) ──────────────────
    dim_date = (trips_raw
        .select(F.to_date("date").alias("full_date"))
        .distinct()
        .withColumn("date_key",    F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("day_of_week", F.dayofweek("full_date").cast("smallint"))
        .withColumn("day_name",    F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend",  F.dayofweek("full_date").isin([1, 7]))
        .withColumn("month",       F.month("full_date").cast("smallint"))
        .withColumn("quarter",     F.quarter("full_date").cast("smallint"))
        .withColumn("year",        F.year("full_date").cast("smallint"))
        .select("date_key", "full_date", "day_of_week", "day_name",
                "is_weekend", "month", "quarter", "year"))
    dim_date.cache().count()
    write_doris(dim_date, "dim_date")
    log("dim_date done")

    # ── dim_time  (static 24-hour lookup — idempotent) ────────────────────
    dim_time = (spark.range(24)
        .withColumn("time_key",   F.col("id").cast("smallint"))
        .withColumn("hour_24",    F.col("id").cast("smallint"))
        .withColumn("hour_label", F.concat(F.lpad(F.col("id").cast("string"), 2, "0"), F.lit(":00")))
        .withColumn("time_slot",
            F.when(F.col("id") < 5,  "Early Morning")
             .when(F.col("id") < 9,  "Morning Peak")
             .when(F.col("id") < 12, "Mid Morning")
             .when(F.col("id") < 14, "Noon")
             .when(F.col("id") < 17, "Afternoon")
             .when(F.col("id") < 20, "Evening Peak")
             .otherwise("Night"))
        .withColumn("is_peak", F.col("id").isin([6, 7, 8, 17, 18, 19]))
        .select("time_key", "hour_24", "hour_label", "time_slot", "is_peak"))
    dim_time.cache().count()
    write_doris(dim_time, "dim_time")
    log("dim_time done")

    # ── dim_direction  (static 2-row lookup — idempotent) ─────────────────
    dim_direction = (spark.createDataFrame(
        [(0, 0, "Chiều đi"), (1, 1, "Chiều về")],
        ["direction_key", "direction_code", "direction_name"])
        .withColumn("direction_key", F.col("direction_key").cast("smallint")))
    dim_direction.cache().count()
    write_doris(dim_direction, "dim_direction")
    log("dim_direction done")

    # ── Schedule matching (date-agnostic nearest-departure match) ─────────
    def _parse_time_str(col_name):
        parts = F.split(F.col(col_name), ":")
        return parts.getItem(0).cast("int") * 3600 + parts.getItem(1).cast("int") * 60

    sched_all = (schedules_raw
        .withColumn("sched_dep_sec", _parse_time_str("departure_time"))
        .withColumn("sched_arr_sec", _parse_time_str("arrival_time"))
        .select(
            F.col("route_id").cast("int").alias("sched_route_id"),
            F.col("direction").cast("int").alias("sched_direction"),
            "sched_dep_sec", "sched_arr_sec")
        .dropDuplicates(["sched_route_id", "sched_direction", "sched_dep_sec"]))
    n_sched = sched_all.cache().count()
    log(f"Schedule entries (date-agnostic): {n_sched}")

    stop_agg = (stop_times_raw
        .groupBy("trip_id")
        .agg(
            F.count("station_id").alias("num_stops"),
            F.sum("dwell_time").alias("total_dwell_sec")))

    trips_enriched = (trips_raw
        .withColumn("trip_date", F.to_date("date"))
        .join(stop_agg, "trip_id", "left"))
    log(f"Trips to process: {trips_enriched.cache().count()}")

    trips_x_sched = (trips_enriched
        .join(
            F.broadcast(sched_all),
            on=[trips_enriched.route_id.cast("int") == sched_all.sched_route_id,
                trips_enriched.direction.cast("int") == sched_all.sched_direction],
            how="left")
        .drop("sched_route_id", "sched_direction")
        .withColumn("_tdiff", F.abs(F.col("start_time") - F.col("sched_dep_sec"))))

    min_tdiff = trips_x_sched.groupBy("trip_id").agg(F.min("_tdiff").alias("_min_tdiff"))
    trips_matched = (trips_x_sched
        .join(min_tdiff, "trip_id")
        .filter((F.col("_tdiff") == F.col("_min_tdiff")) | F.col("_tdiff").isNull())
        .withColumn("sched_dep_sec",
            F.when(F.col("_min_tdiff") <= 1800, F.col("sched_dep_sec"))
             .otherwise(F.lit(None).cast("int")))
        .withColumn("sched_arr_sec",
            F.when(F.col("_min_tdiff") <= 1800, F.col("sched_arr_sec"))
             .otherwise(F.lit(None).cast("int")))
        .drop("_tdiff", "_min_tdiff")
        .dropDuplicates(["trip_id"]))
    log("Schedule match done")

    # ── Lookup helpers (always use is_current rows) ────────────────────────
    lkp_date     = dim_date.select("date_key", F.col("full_date").alias("lkp_date"))
    lkp_time_ft  = dim_time.select(
        F.col("time_key").alias("start_time_key"),
        F.col("hour_24").alias("lkp_hour_ft"))
    lkp_dir_ft   = dim_direction.select(
        "direction_key",
        F.col("direction_code").cast("int").alias("lkp_dir_code_ft"))
    lkp_route_ft = dim_route.select(
        "route_key",
        F.col("route_id").alias("lkp_route_id_ft"))
    lkp_drv_ft   = dim_driver.select(
        F.col("driver_key"),
        F.col("driver_id").alias("lkp_drv_id_ft"))
    lkp_veh_ft   = dim_vehicle.select(
        F.col("vehicle_key"),
        F.col("vehicle_id").alias("lkp_veh_id_ft"))

    # ── fact_trip ──────────────────────────────────────────────────────────
    fact_trip = (trips_matched
        .join(F.broadcast(lkp_date),
              trips_matched.trip_date == F.col("lkp_date"), "left")
        .join(F.broadcast(lkp_time_ft),
              (F.col("start_time") / 3600).cast("int") % 24 == F.col("lkp_hour_ft"), "left")
        .join(F.broadcast(lkp_dir_ft),
              trips_matched.direction.cast("int") == F.col("lkp_dir_code_ft"), "left")
        .join(F.broadcast(lkp_route_ft),
              trips_matched.route_id.cast("int") == F.col("lkp_route_id_ft"), "left")
        .join(F.broadcast(lkp_drv_ft),
              trips_matched.driver_id == F.col("lkp_drv_id_ft"), "left")
        .join(F.broadcast(lkp_veh_ft),
              trips_matched.vehicle_id == F.col("lkp_veh_id_ft"), "left")
        # Deterministic key (not monotonically_increasing_id): this table is a
        # full rebuild from trips every run, written with mode("append"). A
        # non-deterministic key would get a different value each run for the
        # same logical trip, so Doris's UNIQUE KEY dedup could never recognize
        # re-runs as updates -- rows would just accumulate as duplicates.
        # xxhash64 of the natural key (trip_id) makes re-runs idempotent.
        .withColumn("trip_key",        F.xxhash64(F.col("trip_id")))
        .withColumn("start_delay_sec", F.col("start_time") - F.col("sched_dep_sec"))
        .withColumn("end_delay_sec",   F.col("end_time")   - F.col("sched_arr_sec"))
        .withColumn("is_on_time",
            F.when(F.col("end_delay_sec").isNull(), None)
             .otherwise(
                (F.col("end_delay_sec") >= -60) & (F.col("end_delay_sec") <= ON_TIME_SEC)))
        .withColumn("is_early",
            F.when(F.col("end_delay_sec").isNull(), None)
             .otherwise(F.col("end_delay_sec") < -60))
        .withColumn("is_late",
            F.when(F.col("end_delay_sec").isNull(), None)
             .otherwise(F.col("end_delay_sec") > ON_TIME_SEC))
        .select(
            "trip_key", "trip_id", "date_key", "start_time_key", "direction_key",
            "route_key", "driver_key", "vehicle_key",
            F.col("start_time").alias("actual_start_sec"),
            F.col("end_time").alias("actual_end_sec"),
            F.col("travel_time").alias("actual_travel_sec"),
            F.col("sched_dep_sec").alias("scheduled_dep_sec"),
            F.col("sched_arr_sec").alias("scheduled_arr_sec"),
            "start_delay_sec", "end_delay_sec",
            "num_stops", "total_dwell_sec",
            "is_on_time", "is_early", "is_late"))
    n_fact_trip = fact_trip.cache().count()
    log(f"fact_trip rows: {n_fact_trip}")
    write_doris(fact_trip, "fact_trip")
    log("fact_trip done")

    # ── fact_stop_event ────────────────────────────────────────────────────
    trip_ctx = trips_enriched.select(
        "trip_id",
        F.col("route_id").alias("t_route_id"),
        F.col("direction").alias("t_direction"),
        F.col("driver_id").alias("t_driver_id"),
        F.col("vehicle_id").alias("t_vehicle_id"),
        F.col("trip_date").alias("t_date"))

    lkp_date2  = dim_date.select(
        F.col("date_key").alias("se_date_key"),
        F.col("full_date").alias("lkp_date2"))
    lkp_time2  = dim_time.select(
        F.col("time_key"),
        F.col("hour_24").alias("lkp_hour2"))
    lkp_stn    = dim_station.select(
        F.col("station_key"),
        F.col("station_id").alias("lkp_stn_id"))
    lkp_route2 = dim_route.select(
        F.col("route_key").alias("se_route_key"),
        F.col("route_id").alias("lkp_route_id2"))
    lkp_drv2   = dim_driver.select(
        F.col("driver_key").alias("se_drv_key"),
        F.col("driver_id").alias("lkp_drv_id2"))
    lkp_veh2   = dim_vehicle.select(
        F.col("vehicle_key").alias("se_veh_key"),
        F.col("vehicle_id").alias("lkp_veh_id2"))
    lkp_dir2   = dim_direction.select(
        F.col("direction_key").alias("se_dir_key"),
        F.col("direction_code").cast("int").alias("lkp_dir_code2"))

    fact_stop_event = (stop_times_raw
        .join(trip_ctx, "trip_id", "left")
        .join(F.broadcast(lkp_date2),
              F.col("t_date") == F.col("lkp_date2"), "left")
        .join(F.broadcast(lkp_time2),
              (F.col("arrival_time") / 3600).cast("int") % 24 == F.col("lkp_hour2"), "left")
        .join(F.broadcast(lkp_stn),
              stop_times_raw.station_id.cast("int") == F.col("lkp_stn_id"), "left")
        .join(F.broadcast(lkp_route2),
              F.col("t_route_id").cast("int") == F.col("lkp_route_id2"), "left")
        .join(F.broadcast(lkp_drv2),
              F.col("t_driver_id") == F.col("lkp_drv_id2"), "left")
        .join(F.broadcast(lkp_veh2),
              F.col("t_vehicle_id") == F.col("lkp_veh_id2"), "left")
        .join(F.broadcast(lkp_dir2),
              F.col("t_direction").cast("int") == F.col("lkp_dir_code2"), "left")
        # Deterministic key, same reasoning as trip_key above: this table is a
        # full rebuild from stop_times every run. Natural key is
        # (trip_id, stop_order) -- matches stop_times' own UNIQUE KEY
        # (trip_id, station_id) grain, using stop_order instead of station_id
        # since a route could in principle revisit the same station twice.
        .withColumn("stop_event_key", F.xxhash64(F.col("trip_id"), F.col("order")))
        .withColumn("is_long_dwell",  F.col("dwell_time") > 120)
        .select(
            "stop_event_key", "trip_id",
            F.col("se_date_key").alias("date_key"),
            "time_key",
            "station_key",
            F.col("se_route_key").alias("route_key"),
            F.col("se_drv_key").alias("driver_key"),
            F.col("se_veh_key").alias("vehicle_key"),
            F.col("se_dir_key").alias("direction_key"),
            F.col("order").alias("stop_order"),
            F.col("arrival_time").alias("arrival_sec"),
            F.col("departure_time").alias("departure_sec"),
            F.col("dwell_time").alias("dwell_sec"),
            "is_long_dwell"))
    n_fse = fact_stop_event.cache().count()
    log(f"fact_stop_event rows: {n_fse}")
    write_doris(fact_stop_event, "fact_stop_event")
    log("fact_stop_event done")

    # ── Schedule match rate ────────────────────────────────────────────────────
    _sched_matched = _metrics_query(
        "SELECT COUNT(*) FROM fact_trip WHERE scheduled_dep_sec IS NOT NULL"
    )[0][0] if _METRICS_OK else None
    _sched_total   = n_fact_trip if n_fact_trip else 1
    sched_match_rate = (float(_sched_matched) / _sched_total
                        if _sched_matched is not None else None)

    elapsed = time.time() - t_wall_start
    log(f"=== ETL complete in {elapsed / 60:.1f} min — all star schema tables written to Doris ===")

    if _METRICS_OK:
        _run_id = f"gtfs_to_star_{TODAY}_{_started_at.strftime('%Y%m%d_%H%M%S')}"
        try:
            emit_pipeline_run({
                "run_id":               _run_id,
                "pipeline":             os.getenv("PIPELINE_LABEL", "gtfs_to_star"),
                "run_date":             TODAY,
                "started_at":           _started_at.strftime("%Y-%m-%d %H:%M:%S"),
                "finished_at":          _datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                "duration_sec":         round(elapsed, 1),
                "status":               "success",
                "dim_records_new":      _scd2_new,
                "dim_records_expired":  _scd2_expired,
                "fact_trip_out":        n_fact_trip,
                "fact_stop_event_out":  n_fse,
                "sched_match_rate":     round(sched_match_rate, 4) if sched_match_rate else None,
            })
            log(f"Metrics emitted → pipeline_runs (run_id={_run_id})")
        except Exception as _e:
            log(f"WARNING: metrics emit failed: {_e}")

    spark.stop()


try:
    main()
except Exception as _exc:
    _tb = traceback.format_exc()
    print(_tb, flush=True)
    if _METRICS_OK:
        try:
            from datetime import datetime as _dt2
            emit_pipeline_run({
                "run_id":       f"gtfs_to_star_failed_{_dt2.utcnow().strftime('%Y%m%d_%H%M%S')}",
                "pipeline":     os.getenv("PIPELINE_LABEL", "gtfs_to_star"),
                "run_date":     TODAY,
                "started_at":   _dt2.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
                "status":       "failed",
                "error_message": str(_exc)[:1000],
            })
        except Exception:
            pass
    sys.exit(1)
