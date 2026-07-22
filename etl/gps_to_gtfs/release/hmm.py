"""Optimized drop-in replacement for hmm.py.

Key changes vs. the original:
  - map_to_nearest_stop: single (N x M) NumPy broadcast replaces iterrows loop
  - viterbi: precomputed (T, 3) emission matrix + vectorized inner state loop in log-space
  - extract_trip_metrics Pass 1: NumPy boolean masking replaces iterrows dwell scan
"""

import numpy as np
import pandas as pd

from utils import vectorized_haversine
from gps_mapping import bus_trajectory_mapping

from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

# =====================================================================
# SECTION 1: Vectorized stop proximity mapping

def map_to_nearest_stop(gps_df, stops_df, buffer_radius=30):
    """Map every GPS row to its nearest stop in one NumPy broadcast.

    Replaces the original iterrows loop with a single (N_gps x N_stops)
    distance matrix operation.
    """
    stop_lats = stops_df["stop_lat"].values   # (M,)
    stop_lngs = stops_df["stop_lng"].values   # (M,)
    stop_ids  = stops_df["stop_id"].values    # (M,)

    gps_lats = gps_df["ver_lat"].values[:, None]  # (N, 1)
    gps_lngs = gps_df["ver_lng"].values[:, None]  # (N, 1)

    # One call → (N, M) distance matrix via NumPy broadcasting
    dist_matrix = vectorized_haversine(gps_lats, gps_lngs, stop_lats, stop_lngs)

    min_idx  = np.argmin(dist_matrix, axis=1)                         # (N,)
    min_dist = dist_matrix[np.arange(len(gps_df)), min_idx]           # (N,)

    gps_df = gps_df.copy()
    gps_df["nearest_stop_id"] = stop_ids[min_idx]
    gps_df["D_t"]             = min_dist
    gps_df["in_buffer"]       = (min_dist <= buffer_radius).astype(int)
    return gps_df


# =====================================================================
# SECTION 2: HMM configuration (identical to original)

STATES    = ["Travel", "Dwell", "Outage"]
STATE_MAP = {0: "Travel", 1: "Dwell", 2: "Outage"}

PI = np.array([0.8, 0.1, 0.1])

TRANSITIONS = np.array([
    [0.85, 0.10, 0.05],
    [0.15, 0.80, 0.05],
    [0.40, 0.10, 0.50],
])

# Pre-computed log versions for the DP
_LOG_PI    = np.log(PI + 1e-300)
_LOG_TRANS = np.log(TRANSITIONS + 1e-300)


# =====================================================================
# SECTION 3: Vectorized emission matrix + Viterbi

def _emission_matrix(dt, in_buffer, door_open):
    """Return log emission probabilities for all T timesteps: shape (T, 3).

    Computes all three states simultaneously via NumPy arrays, replacing
    the original scalar get_emission_prob called T*3 times.
    """
    N = len(dt)

    # --- Travel (state 0) & Dwell (state 1) share the same p_dt formula
    p_dt_td = np.maximum(np.exp(-0.5 * ((dt - 10) / 5) ** 2), 0.01)
    # --- Outage (state 2) has its own p_dt
    p_dt_o  = np.where(dt > 15, 1.0 - np.exp(-(dt - 10) / 10), 0.01)

    buf_1  = in_buffer == 1
    door_1 = door_open == 1

    emit = np.column_stack([
        # Travel
        p_dt_td
        * np.where(buf_1, 0.10, 0.90)
        * np.where(door_1, 0.01, 0.99),
        # Dwell
        p_dt_td
        * np.where(buf_1, 0.95, 0.05)
        * np.where(door_1, 0.90, 0.40),
        # Outage
        p_dt_o
        * np.full(N, 0.50)
        * np.full(N, 0.50),
    ])  # (T, 3)

    return np.log(np.maximum(emit, 1e-300))


def viterbi(obs_df):
    """Viterbi decoding in log-space with vectorized inner loop.

    The outer loop over T timesteps is kept (sequential DP dependency).
    The inner loop over 3 states is replaced by NumPy max/argmax over
    the (3, 3) transition score matrix.
    """
    N, K = len(obs_df), 3

    log_emit = _emission_matrix(
        obs_df["dt"].values,
        obs_df["in_buffer"].values,
        obs_df["door_open"].values,
    )  # (N, K)

    log_T1 = np.full((K, N), -np.inf)
    T2     = np.zeros((K, N), dtype=int)

    log_T1[:, 0] = _LOG_PI + log_emit[0]

    for i in range(1, N):
        # trans_scores[k, j] = log_T1[k, i-1] + LOG_TRANS[k, j]  — shape (K, K)
        trans_scores = log_T1[:, i - 1, None] + _LOG_TRANS
        T2[:, i]     = np.argmax(trans_scores, axis=0)           # best prev state
        log_T1[:, i] = np.max(trans_scores, axis=0) + log_emit[i]

    z       = np.zeros(N, dtype=int)
    z[N - 1] = np.argmax(log_T1[:, N - 1])
    for i in range(N - 1, 0, -1):
        z[i - 1] = T2[z[i], i]

    return [STATE_MAP[s] for s in z]


# =====================================================================
# SECTION 4: Vectorized trip-metrics extraction

def extract_trip_metrics(df, stops_df):
    """Extract stop-level arrival/dwell/departure times.

    Pass 1 (dwell detection) is rewritten with NumPy boolean masking.
    Pass 2 (stop-by-stop assembly) keeps the original structure but
    uses pre-extracted NumPy arrays to avoid repeated attribute lookups.
    """
    states   = df["hmm_state"].values
    times    = df["time_in_seconds"].values
    stop_ids = df["nearest_stop_id"].values
    dt_arr   = df["dt"].values
    ver_lats = df["ver_lat"].values
    ver_lngs = df["ver_lng"].values
    in_buf   = df["in_buffer"].values

    # --- PASS 1: vectorized dwell-segment detection
    is_dwell    = states == "Dwell"
    prev_dwell  = np.concatenate([[False], is_dwell[:-1]])
    next_dwell  = np.concatenate([is_dwell[1:], [False]])

    dwell_starts = np.where(is_dwell & ~prev_dwell)[0]
    dwell_ends   = np.where(is_dwell & ~next_dwell)[0]

    hmm_dwells = {}
    for s, e in zip(dwell_starts, dwell_ends):
        sid = stop_ids[s]
        if sid not in hmm_dwells:
            arr_t   = float(times[s - 1]) if s > 0 else float(times[s])
            dwell_t = float(dt_arr[s : e + 1].sum())
            hmm_dwells[sid] = {"arrival_time": arr_t, "dwell_time": dwell_t}

    # --- PASS 2: stop-by-stop metrics
    metrics  = []
    n_stops  = len(stops_df)
    stop_arr = stops_df.reset_index(drop=True)

    for idx in range(n_stops):
        stop_row = stop_arr.iloc[idx]
        stop_id  = stop_row["stop_id"]
        stop_lat = stop_row["stop_lat"]
        stop_lng = stop_row["stop_lng"]

        if idx == 0:
            arr = float(times[0])
            metrics.append({"stop_id": stop_id, "arrival_time": arr,
                            "dwell_time": 0, "departure_time": arr})

        elif idx == n_stops - 1:
            mask = (stop_ids == stop_id) & (in_buf == 1)
            arr  = float(times[mask][0]) if mask.any() else float(times[-1])
            metrics.append({"stop_id": stop_id, "arrival_time": arr,
                            "dwell_time": 0, "departure_time": arr})

        elif stop_id in hmm_dwells:
            arr = hmm_dwells[stop_id]["arrival_time"]
            dw  = hmm_dwells[stop_id]["dwell_time"]
            metrics.append({"stop_id": stop_id, "arrival_time": arr,
                            "dwell_time": dw, "departure_time": arr + dw})

        else:
            # Vectorized nearest-point interpolation
            dists       = vectorized_haversine(stop_lat, stop_lng, ver_lats, ver_lngs)
            closest_idx = int(np.argmin(dists))

            if closest_idx == 0:
                p1_idx, p2_idx = 0, 1
            elif closest_idx == len(df) - 1:
                p1_idx, p2_idx = len(df) - 2, len(df) - 1
            elif dists[closest_idx - 1] < dists[closest_idx + 1]:
                p1_idx, p2_idx = closest_idx - 1, closest_idx
            else:
                p1_idx, p2_idx = closest_idx, closest_idx + 1

            d1, d2 = float(dists[p1_idx]), float(dists[p2_idx])
            t1, t2 = float(times[p1_idx]), float(times[p2_idx])
            total  = d1 + d2
            arr    = t1 if total == 0 else t1 + (t2 - t1) * (d1 / total)
            metrics.append({"stop_id": stop_id, "arrival_time": arr,
                            "dwell_time": 0, "departure_time": arr})

    return pd.DataFrame(metrics).sort_values("arrival_time").reset_index(drop=True)


# =====================================================================
# SECTION 5: applyInPandas wrapper (identical contract to original)

STOP_TIMES_SCHEMA = StructType([
    StructField("trip_id",        StringType(),  True),
    StructField("route_id",       StringType(),  True),
    StructField("direction",      IntegerType(), True),
    StructField("vehicle",        StringType(),  True),
    StructField("driver",         StringType(),  True),
    StructField("date",           StringType(),  True),
    StructField("station_id",     StringType(),  True),
    StructField("arrival_time",   DoubleType(),  True),
    StructField("dwell_time",     DoubleType(),  True),
    StructField("departure_time", DoubleType(),  True),
    StructField("order",          IntegerType(), True),
])

_STOP_TIMES_COLS = [f.name for f in STOP_TIMES_SCHEMA]


def make_trip_processor(bc_route_geometry, route_id_hpc):
    """Return an applyInPandas-compatible function (same signature as original)."""

    def process_trip(pdf):
        empty = pd.DataFrame(columns=_STOP_TIMES_COLS)
        if pdf.empty or len(pdf) < 3:
            return empty

        route_no  = int(pdf["routeNo"].iloc[0])
        direction = int(pdf["direction"].iloc[0])
        trip_id   = pdf["trip_id"].iloc[0]
        vehicle   = pdf["vehicle"].iloc[0]
        driver    = str(pdf["driver"].iloc[0])
        date      = pdf["date"].iloc[0]
        route_id  = str(route_id_hpc.get(str(route_no), route_no))

        try:
            _, outbound_path, inbound_path, outbound_stops, inbound_stops = \
                bc_route_geometry.value[route_no]
        except KeyError:
            return empty

        trip_path = outbound_path if direction == 0 else inbound_path
        stops_geo = outbound_stops if direction == 0 else inbound_stops

        try:
            pdf = pdf.reset_index(drop=True)
            pdf.insert(0, "traj_id", range(1, len(pdf) + 1))
            mapped = bus_trajectory_mapping(paths=trip_path, bus_trajectory=pdf, error_radius=35)
            mapped = mapped.dropna(subset=["point_id"]).reset_index(drop=True)

            if mapped.empty:
                return empty

            gps_df              = map_to_nearest_stop(mapped, stops_geo, buffer_radius=50)
            gps_df["dt"]        = gps_df["time_in_seconds"].diff().fillna(10)
            gps_df["hmm_state"] = viterbi(gps_df)

            metrics = extract_trip_metrics(gps_df, stops_geo)
            metrics = metrics.astype({
                "arrival_time":   float,
                "dwell_time":     float,
                "departure_time": float,
            })

            metrics["trip_id"]   = trip_id
            metrics["route_id"]  = route_id
            metrics["direction"] = direction
            metrics["vehicle"]   = vehicle
            metrics["driver"]    = driver
            metrics["date"]      = date
            metrics["order"]     = range(1, len(metrics) + 1)
            metrics.rename(columns={"stop_id": "station_id"}, inplace=True)

            return metrics[_STOP_TIMES_COLS].astype(
                {"direction": "int32", "order": "int32", "station_id": str}
            )

        except Exception:
            return empty

    return process_trip
