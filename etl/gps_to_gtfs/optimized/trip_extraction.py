import pandas as pd
import geopandas as gpd

from utils import *

import warnings
from pandas.errors import SettingWithCopyWarning
warnings.simplefilter(action="ignore", category=SettingWithCopyWarning)
warnings.simplefilter(action="ignore", category=FutureWarning)
warnings.simplefilter(action="ignore", category=UserWarning)

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

# =====================================================================
# Output schema for the trip-extraction applyInPandas stage

TRAJECTORY_SCHEMA = StructType([
    StructField("routeNo",               IntegerType(), True),
    StructField("trip_by_vehicle",       IntegerType(), True),
    StructField("vehicle",               StringType(),  True),
    StructField("date",                  StringType(),  True),
    StructField("driver",                StringType(),  True),
    StructField("direction",             IntegerType(), True),
    StructField("door_open",             BooleanType(), True),
    StructField("time_in_seconds",       LongType(),    True),
    StructField("lat",                   DoubleType(),  True),
    StructField("lng",                   DoubleType(),  True),
    StructField("inx",                   LongType(),    True),
    # CTS stats — constant per (routeNo, vehicle, date) group
    StructField("total_segmented_rows",  IntegerType(), True),
    StructField("group_segmented",       IntegerType(), True),
])

_TRAJECTORY_COLS = [f.name for f in TRAJECTORY_SCHEMA]


# =====================================================================
# Original pandas pipeline (unchanged — runs inside applyInPandas)

TERMINAL_BUFFER_METERS = 100


def trip_segmentation(gps_trips_data, route_terminals):
    """Segment trips by detecting terminal entry/exit points from GPS data.

    Processing steps:
      1. Convert to GeoDataFrames and reproject to local CRS for accurate distance calculations
      2. Use spatial join to efficiently identify GPS points within terminal buffers
      3. Group consecutive terminal points and classify as entry or exit based on time
      4. Assign unique trip IDs to paired entry/exit sequences
      5. Filter out incomplete trips (requiring both entry and exit points)

    Args:
        gps_trips_data (pd.DataFrame): GPS records with 'lat', 'lng', 'time_in_seconds' columns.
        route_terminals (pd.DataFrame): Terminal info with 'Lat', 'Lng', 'StopId' columns.

    Returns:
        pd.DataFrame: Trip terminal points with 'trip_by_vehicle', 'bus_stop', 'entry/exit' columns.
    """
    # --- Data Preparation & Coordinate System Conversion
    gps_trips_data = gpd.GeoDataFrame(
        gps_trips_data,
        geometry=gpd.points_from_xy(gps_trips_data.lng, gps_trips_data.lat),
        crs="EPSG:4326",
    )
    route_terminals = gpd.GeoDataFrame(
        route_terminals,
        geometry=gpd.points_from_xy(route_terminals.Lng, route_terminals.Lat),
        crs="EPSG:4326",
    )

    gps_trips_data  = gps_trips_data.to_crs("EPSG:3405")
    route_terminals = route_terminals.to_crs("EPSG:3405")

    # --- Identify GPS Points Within Terminal Buffers
    route_terminals_buffer = gpd.GeoDataFrame(
        route_terminals,
        geometry=route_terminals.geometry.buffer(TERMINAL_BUFFER_METERS),
    )

    gps_trips_data["bus_stop"] = None
    for stop_idx in range(len(route_terminals)):
        terminal_geom = route_terminals_buffer.iloc[stop_idx].geometry
        in_buffer = gps_trips_data.geometry.within(terminal_geom)
        gps_trips_data.loc[in_buffer, "bus_stop"] = route_terminals.iloc[stop_idx]["StopId"]

    trip_ends = gps_trips_data.dropna(subset=["bus_stop"]).copy()
    trip_ends = trip_ends.reset_index(drop=True)

    # --- Group Terminal Points & Classify Entry/Exit
    trip_ends["grouped_ends"] = (trip_ends["bus_stop"].shift() != trip_ends["bus_stop"]).cumsum()

    trip_ends["entry/exit"] = None
    for group_id, group in trip_ends.groupby("grouped_ends"):
        min_time_idx = group["time_in_seconds"].idxmin()
        max_time_idx = group["time_in_seconds"].idxmax()
        trip_ends.loc[min_time_idx, "entry/exit"] = "1"
        trip_ends.loc[max_time_idx, "entry/exit"] = "0"

    trip_ends = trip_ends.dropna(subset=["entry/exit"]).reset_index(drop=True)

    # --- Assign Unique Trip IDs
    trip_ends["trip_by_vehicle"] = None
    trip_id = 0
    for i in range(len(trip_ends) - 1):
        if trip_ends.at[i, "bus_stop"] != trip_ends.at[i + 1, "bus_stop"]:
            trip_id += 1
        trip_ends.loc[i, "trip_by_vehicle"] = trip_id
    if len(trip_ends) > 0:
        trip_ends.loc[len(trip_ends) - 1, "trip_by_vehicle"] = trip_id

    trip_ends["trip_by_vehicle"] = trip_ends["trip_by_vehicle"].astype("Int64")

    trip_ends = trip_ends.groupby("trip_by_vehicle").filter(lambda x: len(x) >= 2)
    trip_ends = trip_ends.reset_index(drop=True)

    return trip_ends


def trip_extraction(trip_ends, route_terminals):
    """Extract structured trip metadata from terminal entry/exit points.

    Processing steps:
      1. Pair consecutive entry/exit points to form complete trips
      2. Determine trip direction based on start terminal
      3. Calculate trip duration and temporal features

    Args:
        trip_ends (pd.DataFrame): Terminal entry/exit points from trip_segmentation().
        route_terminals (pd.DataFrame): Terminal info with 'StopId' column (2 terminals).

    Returns:
        pd.DataFrame: Structured trip data with columns: trip_by_vehicle, vehicle, date,
                      start_terminal, end_terminal, direction, start_time, end_time,
                      duration, day_of_week, hour_of_day.
    """
    bus_trips = trip_ends.copy()

    bus_trips[["end_time", "end_terminal"]] = bus_trips[["time_in_seconds", "bus_stop"]].shift(-1)
    bus_trips = bus_trips[bus_trips["entry/exit"] == "1"].copy()
    bus_trips = bus_trips.reset_index(drop=True)

    cols_to_drop = [c for c in ["geometry", "grouped_ends", "entry/exit"] if c in bus_trips.columns]
    bus_trips = bus_trips.drop(cols_to_drop, axis=1, errors="ignore")

    bus_trips.insert(0, "trip_by_vehicle", bus_trips.pop("trip_by_vehicle"))
    bus_trips.rename(columns={"time_in_seconds": "start_time", "bus_stop": "start_terminal"}, inplace=True)

    end_terminal_id = route_terminals.iloc[1]["StopId"]
    bus_trips["direction"] = (bus_trips["start_terminal"] == end_terminal_id).astype(int)

    bus_trips["duration"]    = bus_trips["end_time"] - bus_trips["start_time"]
    bus_trips["day_of_week"] = pd.to_datetime(bus_trips["date"]).dt.weekday
    bus_trips["hour_of_day"] = bus_trips["start_time"].astype(int) // 3600

    final_cols = [
        "trip_by_vehicle", "vehicle", "date", "start_terminal", "end_terminal",
        "direction", "start_time", "end_time", "duration", "day_of_week", "hour_of_day", "inx",
    ]
    bus_trips = bus_trips[[c for c in final_cols if c in bus_trips.columns]]
    return bus_trips.reset_index(drop=True)


def trajectory_extraction(gps_trips, trip_ends, extracted_trips):
    """Associate GPS trajectory points with trip IDs and metadata.

    Processing steps:
      1. Merge GPS data with terminal entry/exit points
      2. Forward-fill trip IDs to assign all GPS points between terminals to their trip
      3. Remove GPS points not part of any complete trip
      4. Add trip direction and other metadata to GPS points

    Args:
        gps_trips (pd.DataFrame): Raw GPS records with 'inx' column.
        trip_ends (pd.DataFrame): Terminal entry/exit points from trip_segmentation() with 'trip_by_vehicle'.
        extracted_trips (pd.DataFrame): Extracted trip metadata from trip_extraction().

    Returns:
        pd.DataFrame: GPS trajectory with trip_by_vehicle, direction, and other trip metadata.
    """
    terminal_data = trip_ends[["inx", "bus_stop", "trip_by_vehicle"]].copy()

    trip_trajectory = pd.merge(left=gps_trips, right=terminal_data, on="inx", how="left")

    trip_trajectory["trip_by_vehicle"] = pd.to_numeric(
        trip_trajectory["trip_by_vehicle"], errors="coerce"
    )

    if "vehicle" in trip_trajectory.columns and "date" in trip_trajectory.columns:
        trip_trajectory["trip_by_vehicle"] = trip_trajectory.groupby(
            ["vehicle", "date"]
        )["trip_by_vehicle"].ffill()

    trip_trajectory = trip_trajectory.dropna(subset=["trip_by_vehicle"]).copy()
    trip_trajectory["trip_by_vehicle"] = trip_trajectory["trip_by_vehicle"].astype(int)

    direction_map = dict(zip(extracted_trips["trip_by_vehicle"], extracted_trips["direction"]))
    trip_trajectory["direction"] = trip_trajectory["trip_by_vehicle"].map(direction_map)

    return trip_trajectory.reset_index(drop=True)


# =====================================================================
# applyInPandas wrapper — called by Spark

def make_trip_extractor(bc_route_geometry):
    """Return an applyInPandas-compatible function for trip extraction.

    The returned function is grouped by (routeNo, vehicle, date) and outputs
    GPS trajectory points labelled with trip IDs and direction.

    Args:
        bc_route_geometry: Spark broadcast variable holding
            {route_no: (terminals, outbound_path, inbound_path, outbound_stops, inbound_stops)}.
    """
    def extract_trips(pdf):
        empty = pd.DataFrame(columns=_TRAJECTORY_COLS)
        if pdf.empty:
            return empty

        route_no = int(pdf["routeNo"].iloc[0])

        try:
            terminals, _, _, _, _ = bc_route_geometry.value[route_no]
        except KeyError:
            return empty

        try:
            segmented = trip_segmentation(gps_trips_data=pdf, route_terminals=terminals)
            if segmented.empty:
                return empty

            extracted = trip_extraction(trip_ends=segmented, route_terminals=terminals)
            if extracted.empty:
                return empty

            trajectory = trajectory_extraction(gps_trips=pdf, trip_ends=segmented, extracted_trips=extracted)
            if trajectory.empty:
                return empty

            trajectory["routeNo"] = route_no

            # CTS stats carried as constant columns on every trajectory row
            trajectory["total_segmented_rows"] = len(segmented)
            trajectory["group_segmented"]      = int(segmented["trip_by_vehicle"].nunique())

            # Ensure all schema columns are present with correct dtypes
            for col in _TRAJECTORY_COLS:
                if col not in trajectory.columns:
                    trajectory[col] = None

            trajectory = trajectory[_TRAJECTORY_COLS].copy()
            trajectory["routeNo"]               = trajectory["routeNo"].astype("int32")
            trajectory["trip_by_vehicle"]        = trajectory["trip_by_vehicle"].astype("int32")
            trajectory["direction"]              = trajectory["direction"].astype("int32")
            trajectory["time_in_seconds"]        = trajectory["time_in_seconds"].astype("int64")
            trajectory["inx"]                    = trajectory["inx"].astype("int64")
            trajectory["total_segmented_rows"]   = trajectory["total_segmented_rows"].astype("int32")
            trajectory["group_segmented"]        = trajectory["group_segmented"].astype("int32")
            return trajectory

        except Exception:
            return empty

    return extract_trips
