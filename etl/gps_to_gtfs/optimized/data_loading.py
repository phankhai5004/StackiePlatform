from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
)
from pyspark.sql.window import Window

# =====================================================================
# Route geometry (small files — loaded once on driver, then broadcast)

def load_bus_route_data(route_no):
    """Load bus route geometry for one route (runs on driver, returns pandas)."""
    _here = Path(__file__).resolve()
    _REPO_ROOT = next(p for p in [_here, *_here.parents] if (p / "CLAUDE.md").exists())
    route_folder = (_REPO_ROOT / "data" / "hcmc_routes") / str(route_no)
    route_terminals = pd.read_csv(route_folder / "route_terminals.csv")
    outbound_path   = pd.read_csv(route_folder / "stop_path.csv")
    outbound_stops  = pd.read_csv(route_folder / "outbound_stops.csv")
    inbound_path    = pd.read_csv(route_folder / "rev_stop_path.csv")
    inbound_stops   = pd.read_csv(route_folder / "inbound_stops.csv")
    return route_terminals, outbound_path, inbound_path, outbound_stops, inbound_stops


# =====================================================================
# GPS loading — from Doris (production) or CSV (fallback)

def load_table_doris(spark, table, doris_fenodes, doris_user="root", doris_password="", doris_db="gtfs"):
    """Read any Doris table in the given database as a Spark DataFrame."""
    return (
        spark.read
             .format("doris")
             .option("doris.fenodes",          doris_fenodes)
             .option("doris.table.identifier", f"{doris_db}.{table}")
             .option("doris.user",             doris_user)
             .option("doris.password",         doris_password)
             .load()
    )


def load_gps_doris(spark, date_list, doris_fenodes, doris_user="root", doris_password="", doris_db="gtfs"):
    """Read raw GPS records from the Doris `<doris_db>.raw_gps` table.

    Filters to the requested dates via the Doris connector's push-down so only
    the relevant partitions are scanned.  Casts datetime back to string so
    clean_gps_spark() can parse it uniformly.
    """
    date_in = ", ".join(f"'{d}'" for d in date_list)
    sdf = (
        spark.read
             .format("doris")
             .option("doris.fenodes",          doris_fenodes)
             .option("doris.table.identifier", f"{doris_db}.raw_gps")
             .option("doris.user",             doris_user)
             .option("doris.password",         doris_password)
             .option("doris.filter.query",     f"date IN ({date_in})")
             .load()
    )
    # Doris returns datetime as TimestampType and date as DateType;
    # clean_gps_spark expects string columns for both.
    sdf = (
        sdf.withColumn("datetime", F.date_format("datetime", "yyyy-MM-dd HH:mm:ss"))
           .withColumn("date",     F.col("date").cast(StringType()))
    )
    return sdf


def load_gps_spark(spark, data_dir, date_list):
    """Read daily GPS CSVs for the given dates into a single Spark DataFrame.

    Files are expected at <data_dir>/<YYYY-MM-DD>.csv.  The 'date' column is
    read directly from the CSV data (it is already present in each row).
    """
    paths = [
        str(Path(data_dir) / f"{d}.csv")
        for d in date_list
    ]
    sdf = spark.read.csv(paths, header=True, inferSchema=True)

    # Coerce columns that inferSchema sometimes misreads
    sdf = (
        sdf.withColumn("lat",       F.col("lat").cast(DoubleType()))
           .withColumn("lng",       F.col("lng").cast(DoubleType()))
           .withColumn("vehicle",   F.col("vehicle").cast(StringType()))
           .withColumn("driver",    F.col("driver").cast(StringType()))
           .withColumn("date",      F.col("date").cast(StringType()))
           .withColumn("door_up",   F.col("door_up").cast(BooleanType()))
           .withColumn("door_down", F.col("door_down").cast(BooleanType()))
    )
    return sdf


# =====================================================================
# GPS cleaning (Spark)

def clean_gps_spark(sdf):
    """Clean raw GPS Spark DataFrame.

    Steps:
      - Parse datetime string; drop unparseable rows.
      - Compute time_in_seconds (seconds since midnight).
      - Keep only operational hours 03:30–23:30.
      - Deduplicate: keep earliest record per (vehicle, date, time_in_seconds).
      - Derive door_open = door_up OR door_down.
      - Add per-vehicle-day sequential index 'inx'.
    """
    sdf = sdf.withColumn("_dt", F.to_timestamp("datetime", "yyyy-MM-dd HH:mm:ss"))
    sdf = sdf.filter(F.col("_dt").isNotNull())

    sdf = sdf.withColumn(
        "time_in_seconds",
        F.hour("_dt") * 3600 + F.minute("_dt") * 60 + F.second("_dt"),
    )

    OP_START = 3 * 3600 + 30 * 60   # 03:30 → 12 600 s
    OP_END   = 23 * 3600 + 30 * 60  # 23:30 → 84 600 s
    sdf = sdf.filter(
        (F.col("time_in_seconds") >= OP_START) & (F.col("time_in_seconds") <= OP_END)
    )

    # Keep first record per (vehicle, date, time_in_seconds)
    w_dedup = Window.partitionBy("vehicle", "date", "time_in_seconds").orderBy("_dt")
    sdf = (
        sdf.withColumn("_rn", F.row_number().over(w_dedup))
           .filter(F.col("_rn") == 1)
           .drop("_rn")
    )

    sdf = sdf.withColumn("door_open", F.col("door_up") | F.col("door_down"))
    sdf = sdf.drop("_dt", "datetime", "speed", "door_up", "door_down")

    # Sequential index within each vehicle-day (mirrors pandas range-index)
    w_idx = Window.partitionBy("vehicle", "date").orderBy("time_in_seconds")
    sdf = sdf.withColumn("inx", (F.row_number().over(w_idx) - 1).cast(LongType()))

    return sdf
