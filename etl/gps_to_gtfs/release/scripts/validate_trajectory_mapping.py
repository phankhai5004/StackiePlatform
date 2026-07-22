"""Correctness harness: compares bus_trajectory_mapping_scalar() (original)
against bus_trajectory_mapping() (vectorized) on real GPS trajectories for
several real vehicles/routes, asserting point_id matches exactly and
ver_lat/ver_lng match to floating-point tolerance.

Run on stackie3, which has direct Doris access and the deployed gps_mapping.py.
Does not touch the pipeline or write anything -- read-only comparison.
"""
import sys
import time
import numpy as np
import pandas as pd
import mysql.connector

sys.path.insert(0, "/opt/gps_to_gtfs_cluster/etl/gps_to_gtfs")
from gps_mapping import bus_trajectory_mapping, bus_trajectory_mapping_scalar

DORIS_HOST = "103.75.183.3"
DORIS_PORT = 9030
DORIS_USER = "stackie"
DORIS_PASS = "Stackie@DATN253"
DORIS_DB   = "bus_ops"

ROUTE_NO   = 57
DATE       = "2025-04-01"
DATA_DIR   = "/opt/gps_to_gtfs_cluster/data/hcmc_routes/57"
N_VEHICLES = 8


def load_paths():
    return pd.read_csv(f"{DATA_DIR}/stop_path.csv")[["lat", "lng", "point_id"]]


def load_vehicle_trajectories(n_vehicles):
    conn = mysql.connector.connect(
        host=DORIS_HOST, port=DORIS_PORT, user=DORIS_USER, password=DORIS_PASS,
        database=DORIS_DB, connection_timeout=30,
    )
    cur = conn.cursor()
    cur.execute(f"""
        SELECT rv.vehicle FROM route_vehicle rv WHERE rv.route_no = {ROUTE_NO} LIMIT {n_vehicles}
    """)
    vehicles = [r[0] for r in cur.fetchall()]

    trajectories = []
    for v in vehicles:
        cur.execute(f"""
            SELECT datetime, lat, lng FROM raw_gps
            WHERE vehicle = '{v}' AND date = '{DATE}'
            ORDER BY datetime LIMIT 400
        """)
        rows = cur.fetchall()
        if len(rows) < 10:
            continue
        df = pd.DataFrame(rows, columns=["datetime", "lat", "lng"])
        df = df.drop_duplicates(subset=["datetime"]).reset_index(drop=True)
        df.insert(0, "traj_id", range(1, len(df) + 1))
        trajectories.append((v, df))
    cur.close()
    conn.close()
    return trajectories


def compare(vehicle, paths, traj_df):
    scalar_in   = traj_df.copy()
    vectored_in = traj_df.copy()

    t0 = time.time()
    scalar_out = bus_trajectory_mapping_scalar(paths, scalar_in, error_radius=35)
    t_scalar = time.time() - t0

    t0 = time.time()
    vector_out = bus_trajectory_mapping(paths, vectored_in, error_radius=35)
    t_vector = time.time() - t0

    scalar_out = scalar_out.reset_index(drop=True)
    vector_out = vector_out.reset_index(drop=True)

    # point_id: exact match (allowing both-NaN)
    s_pid = scalar_out["point_id"]
    v_pid = vector_out["point_id"]
    pid_mismatch = ~(
        (s_pid == v_pid) | (s_pid.isna() & v_pid.isna())
    )
    n_pid_mismatch = int(pid_mismatch.sum())

    # ver_lat/ver_lng: numeric tolerance where both matched
    both_matched = s_pid.notna() & v_pid.notna() & ~pid_mismatch
    lat_diff = (scalar_out.loc[both_matched, "ver_lat"].astype(float)
                - vector_out.loc[both_matched, "ver_lat"].astype(float)).abs()
    lng_diff = (scalar_out.loc[both_matched, "ver_lng"].astype(float)
                - vector_out.loc[both_matched, "ver_lng"].astype(float)).abs()
    max_lat_diff = float(lat_diff.max()) if len(lat_diff) else 0.0
    max_lng_diff = float(lng_diff.max()) if len(lng_diff) else 0.0

    n_matched_pts = int(s_pid.notna().sum())
    status = "PASS" if n_pid_mismatch == 0 and max_lat_diff < 1e-6 and max_lng_diff < 1e-6 else "FAIL"

    print(f"[{status}] vehicle={vehicle} pts={len(traj_df)} matched={n_matched_pts} "
          f"pid_mismatches={n_pid_mismatch} max_lat_diff={max_lat_diff:.2e} max_lng_diff={max_lng_diff:.2e} "
          f"scalar={t_scalar:.3f}s vector={t_vector:.3f}s speedup={t_scalar/max(t_vector,1e-9):.1f}x")

    if n_pid_mismatch:
        mism = pd.DataFrame({
            "idx": scalar_out.index[pid_mismatch],
            "scalar_pid": s_pid[pid_mismatch].values,
            "vector_pid": v_pid[pid_mismatch].values,
        })
        print(mism.head(10).to_string(index=False))

    return status == "PASS"


def main():
    print("Loading route 57 path geometry ...")
    paths = load_paths()
    print(f"  {len(paths)} path points")

    print(f"Loading {N_VEHICLES} vehicle trajectories for route {ROUTE_NO}, {DATE} ...")
    trajectories = load_vehicle_trajectories(N_VEHICLES)
    print(f"  {len(trajectories)} trajectories loaded")

    all_pass = True
    for vehicle, traj_df in trajectories:
        ok = compare(vehicle, paths, traj_df)
        all_pass = all_pass and ok

    print()
    print("=== VALIDATION " + ("PASSED" if all_pass else "FAILED") + " ===")
    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
