"""
Build ufms.speed_anomaly_oracle: offline ground-truth speed-anomaly labels per
(window, busy cell), the counterpart of bench/oracle_build.py for the anomaly axis.

Scoring is restricted to the *busy* cells the heavy-hitter sketches surface (cells
present in ufms.topk_oracle for the slice) so the anomaly axis sits on top of the
top-K result rather than scanning the whole map. For each such cell the offline
oracle has full-slice hindsight: it computes the cell's median and MAD over all its
per-window mean speeds, then labels a (window, cell) anomalous when its robust z
(|mean - median| / (1.4826*MAD)) crosses the threshold. Congestion (slow) and
incident (fast) windows both qualify.

Uses the same CSV slice the producer streams to Kafka, so oracle and streaming jobs
see identical events (same guarantee as oracle_build.py).

Usage:
    uv run python bench/anomaly_oracle.py --slice medium [--z 3.0] [--min-obs 30] [--dry-run]
"""
import argparse
import statistics
import time
from collections import defaultdict
from pathlib import Path

import h3 as _h3
import pandas as pd
import pymysql

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    WINDOW_SIZE_S, SLIDE_SIZE_S, H3_RESOLUTION,
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    ts_to_dt, stream_load,
)

SLICE_CSV_DIR = {
    "small":  "data/small",
    "medium": "data/medium",
    "large":  "data/large",
}

_MAD_TO_STD = 1.4826  # MAD -> std for a normal distribution


def _h3_cell(lat: float, lon: float) -> str:
    if hasattr(_h3, "latlng_to_cell"):
        return _h3.latlng_to_cell(lat, lon, H3_RESOLUTION)
    return _h3.geo_to_h3(lat, lon, H3_RESOLUTION)


def load_events(csv_dir: Path) -> list[tuple[int, str, float]]:
    """Return sorted (event_t_seconds, h3_cell, speed) from all part-*.csv files."""
    dfs = []
    for p in sorted(csv_dir.glob("part-*.csv")):
        dfs.append(pd.read_csv(p, usecols=["datetime", "x", "y", "speed"]))
    df = pd.concat(dfs, ignore_index=True)
    df = df.dropna(subset=["datetime", "x", "y", "speed"])
    df["datetime"] = df["datetime"].astype("int64")

    print(f"[anomaly-oracle] loaded {len(df):,} events, computing h3 cells …")
    t0 = time.time()
    df["cell"] = [_h3_cell(float(y), float(x)) for x, y in zip(df["x"], df["y"])]
    print(f"[anomaly-oracle] h3 done in {time.time()-t0:.1f}s")

    events = sorted(zip(df["datetime"].tolist(), df["cell"].tolist(),
                        df["speed"].astype(float).tolist()))
    return events


def busy_cells(slice_name: str) -> set[str]:
    """Distinct cells the heavy-hitter oracle marked busy for this slice."""
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT,
                           user=DORIS_USER, password=DORIS_PASS, database="ufms")
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT DISTINCT cell_id FROM topk_oracle WHERE slice=%s",
                        (slice_name,))
            return {r[0] for r in cur.fetchall()}
    finally:
        conn.close()


def collect_window_means(events: list[tuple[int, str, float]],
                         cells: set[str]) -> dict[str, list[tuple[int, float]]]:
    """Two-pointer sliding window -> per-cell list of (window_end, mean_speed).

    Mirrors the O(N) two-pointer in oracle_build.py but tracks (sum, count) of
    speed per cell so each closed window yields a per-cell mean.
    """
    if not events:
        return {}
    t_min, t_max = events[0][0], events[-1][0]
    we_start = ((t_min + WINDOW_SIZE_S) // SLIDE_SIZE_S + 1) * SLIDE_SIZE_S
    we_end   = ((t_max) // SLIDE_SIZE_S + 1) * SLIDE_SIZE_S
    window_ends = range(we_start, we_end + SLIDE_SIZE_S, SLIDE_SIZE_S)
    n_windows = len(window_ends)
    print(f"[anomaly-oracle] {n_windows:,} windows, {len(cells):,} busy cells")

    sums: dict[str, float] = defaultdict(float)
    cnts: dict[str, int] = defaultdict(int)
    per_cell: dict[str, list[tuple[int, float]]] = defaultdict(list)
    left = right = 0
    N = len(events)
    t0 = time.time()

    for w_idx, we in enumerate(window_ends):
        ws = we - WINDOW_SIZE_S
        while right < N and events[right][0] < we:
            _, c, sp = events[right]
            sums[c] += sp
            cnts[c] += 1
            right += 1
        while left < N and events[left][0] < ws:
            _, c, sp = events[left]
            sums[c] -= sp
            cnts[c] -= 1
            if cnts[c] == 0:
                del cnts[c]
                del sums[c]
            left += 1

        for c in cells:
            n = cnts.get(c, 0)
            if n > 0:
                per_cell[c].append((we, sums[c] / n))

        if (w_idx + 1) % 5000 == 0:
            pct = 100 * (w_idx + 1) / n_windows
            print(f"[anomaly-oracle] {w_idx+1:,}/{n_windows:,} ({pct:.1f}%) "
                  f"elapsed={time.time()-t0:.0f}s")
    return per_cell


def label_and_write(per_cell: dict[str, list[tuple[int, float]]], slice_name: str,
                    z_thresh: float, min_obs: int, scale_floor: float,
                    dry_run: bool) -> tuple[int, int]:
    """Robust-z label each (window, cell); stream rows to speed_anomaly_oracle.

    Returns (rows_written, anomalies_labelled).
    """
    batch: list[dict] = []
    BATCH_SIZE = 5000
    total = 0
    n_anom = 0

    for cell, series in per_cell.items():
        if len(series) < min_obs:
            continue  # too few window means for a trustworthy baseline
        means = [m for _, m in series]
        med = statistics.median(means)
        mad = statistics.median([abs(m - med) for m in means])
        # MAD collapses to 0 for sparse outliers in a low-variance cell (most
        # deviations are 0). Floor the scale (km/h) so a real dip still labels
        # while a high-variance cell keeps its larger MAD-based scale.
        denom = max(_MAD_TO_STD * mad, scale_floor)
        for we, m in series:
            z = abs(m - med) / denom
            label = z >= z_thresh
            if label:
                n_anom += 1
            batch.append({
                "window_end": ts_to_dt(we),
                "slice":      slice_name,
                "cell_id":    cell,
                "mean_speed": round(m, 3),
                "robust_z":   round(z, 4),
                "label":      bool(label),
            })
            if len(batch) >= BATCH_SIZE:
                if not dry_run:
                    stream_load("speed_anomaly_oracle", batch)
                total += len(batch)
                batch.clear()

    if batch:
        if not dry_run:
            stream_load("speed_anomaly_oracle", batch)
        total += len(batch)
    return total, n_anom


def main():
    ap = argparse.ArgumentParser(description="Build ufms.speed_anomaly_oracle")
    ap.add_argument("--slice",   default="medium", choices=["small", "medium", "large"])
    ap.add_argument("--z",       type=float, default=3.0, help="robust-z anomaly threshold")
    ap.add_argument("--min-obs", type=int, default=30, dest="min_obs",
                    help="min window-observations per cell before it is scored")
    ap.add_argument("--scale-floor", type=float, default=2.0, dest="scale_floor",
                    help="min robust scale in km/h (floors MAD so sparse dips label)")
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    repo_root = Path(__file__).parent.parent
    csv_dir = repo_root / SLICE_CSV_DIR[args.slice]
    if not csv_dir.exists():
        print(f"[anomaly-oracle] CSV dir not found: {csv_dir}")
        raise SystemExit(1)

    print(f"[anomaly-oracle] slice={args.slice} z={args.z} min_obs={args.min_obs} "
          f"dry_run={args.dry_run}")

    cells = busy_cells(args.slice)
    if not cells:
        print("[anomaly-oracle] WARNING: no busy cells in topk_oracle for this slice; "
              "build bench/oracle_build.py first. Aborting.")
        raise SystemExit(1)

    events = load_events(csv_dir)
    print(f"[anomaly-oracle] total events = {len(events):,}")

    per_cell = collect_window_means(events, cells)
    total, n_anom = label_and_write(per_cell, args.slice, args.z, args.min_obs,
                                    args.scale_floor, args.dry_run)

    rate = 100 * n_anom / total if total else 0.0
    verb = "would write" if args.dry_run else "wrote"
    print(f"[anomaly-oracle] {verb} {total:,} rows to speed_anomaly_oracle "
          f"({n_anom:,} anomalies, {rate:.2f}%)")


if __name__ == "__main__":
    main()
