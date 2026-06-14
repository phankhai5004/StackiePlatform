"""
Build ufms.topk_oracle from pre-exported CSV slice files.

Uses the same 50-vehicle CSV data the producer sends to Kafka, so oracle
and streaming jobs see identical event sets.

Two-pointer O(N) sliding-window algorithm avoids O(N×W) naïve join.

Usage:
    uv run python bench/oracle_build.py --slice medium --k-store 50 [--dry-run]

Writes to ufms.topk_oracle (UNIQUE KEY on window_end, slice, rank — safe to
re-run; existing rows for the same slice are overwritten via MoW).
"""
import argparse
import time
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import h3 as _h3
import pandas as pd

import sys
sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    WINDOW_SIZE_S, SLIDE_SIZE_S, H3_RESOLUTION,
    ts_to_dt, stream_load,
)

SLICE_CSV_DIR = {
    "small":  "data/small",
    "medium": "data/medium",
    "large":  "data/large",
}


def _h3_cell(lat: float, lon: float) -> str:
    if hasattr(_h3, "latlng_to_cell"):
        return _h3.latlng_to_cell(lat, lon, H3_RESOLUTION)
    return _h3.geo_to_h3(lat, lon, H3_RESOLUTION)


def load_events(csv_dir: Path) -> list[tuple[int, str]]:
    """Return sorted list of (event_t_seconds, h3_cell) from all part-*.csv files."""
    dfs = []
    for p in sorted(csv_dir.glob("part-*.csv")):
        dfs.append(pd.read_csv(p, usecols=["datetime", "x", "y"]))
    df = pd.concat(dfs, ignore_index=True)
    df = df.dropna(subset=["datetime", "x", "y"])
    df["datetime"] = df["datetime"].astype("int64")

    print(f"[oracle] loaded {len(df):,} events, computing h3 cells …")
    t0 = time.time()
    df["cell"] = [_h3_cell(float(y), float(x)) for x, y in zip(df["x"], df["y"])]
    print(f"[oracle] h3 done in {time.time()-t0:.1f}s")

    events = sorted(zip(df["datetime"].tolist(), df["cell"].tolist()))
    return events


def build_oracle(events: list[tuple[int, str]], slice_name: str,
                 k_store: int, dry_run: bool) -> int:
    """Sliding-window two-pointer → topk_oracle rows. Returns total rows written."""
    if not events:
        print("[oracle] no events, nothing to do")
        return 0

    t_min = events[0][0]
    t_max = events[-1][0]

    # Window ends: every SLIDE_SIZE_S seconds, from first full window to last
    we_start = ((t_min + WINDOW_SIZE_S) // SLIDE_SIZE_S + 1) * SLIDE_SIZE_S
    we_end   = ((t_max) // SLIDE_SIZE_S + 1) * SLIDE_SIZE_S
    window_ends = range(we_start, we_end + SLIDE_SIZE_S, SLIDE_SIZE_S)
    n_windows = len(window_ends)
    print(f"[oracle] {n_windows:,} windows, t_min={t_min} t_max={t_max}")

    counts: dict[str, int] = defaultdict(int)
    left = right = 0
    N = len(events)
    total_written = 0
    batch: list[dict] = []
    BATCH_SIZE = 5000
    w_idx = 0

    t0 = time.time()
    for we in window_ends:
        ws = we - WINDOW_SIZE_S  # window = [ws, we)

        # Advance right: add events with event_t < we
        while right < N and events[right][0] < we:
            counts[events[right][1]] += 1
            right += 1

        # Advance left: remove events with event_t < ws
        while left < N and events[left][0] < ws:
            c = events[left][1]
            counts[c] -= 1
            if counts[c] == 0:
                del counts[c]
            left += 1

        if not counts:
            w_idx += 1
            continue

        # count desc, then cell_id asc — same deterministic tie-break as the
        # sketches' topk() so the rank-K boundary aligns (exact must score P@K=1.0).
        top = sorted(counts.items(), key=lambda x: (-x[1], x[0]))[:k_store]
        we_dt = ts_to_dt(we)

        for rank, (cell, cnt) in enumerate(top, 1):
            batch.append({
                "window_end": we_dt,
                "slice":      slice_name,
                "rank":       rank,
                "cell_id":    cell,
                "exact_cnt":  cnt,
            })

        if len(batch) >= BATCH_SIZE:
            if not dry_run:
                stream_load("topk_oracle", batch)
            total_written += len(batch)
            batch.clear()

        w_idx += 1
        if w_idx % 5000 == 0:
            pct = 100 * w_idx / n_windows
            elapsed = time.time() - t0
            eta = elapsed / (w_idx / n_windows) - elapsed if w_idx else 0
            print(f"[oracle] {w_idx:,}/{n_windows:,} ({pct:.1f}%) "
                  f"rows_queued={total_written + len(batch):,} "
                  f"eta={eta:.0f}s")

    # Flush remaining
    if batch:
        if not dry_run:
            stream_load("topk_oracle", batch)
        total_written += len(batch)

    elapsed = time.time() - t0
    print(f"[oracle] done: {total_written:,} rows in {elapsed:.1f}s")
    return total_written


def main():
    ap = argparse.ArgumentParser(description="Build ufms.topk_oracle from CSV slice")
    ap.add_argument("--slice",   default="medium", choices=["small", "medium", "large"])
    ap.add_argument("--k-store", type=int, default=50,
                    help="Store top-N per window (default 50, supports K sweeps up to 50)")
    ap.add_argument("--dry-run", action="store_true",
                    help="Compute oracle but skip Doris insert")
    args = ap.parse_args()

    repo_root = Path(__file__).parent.parent
    csv_dir = repo_root / SLICE_CSV_DIR[args.slice]
    if not csv_dir.exists():
        print(f"[oracle] CSV dir not found: {csv_dir}")
        print("Export first: uv run python bm_kafka_spark/export_to_csv.py "
              f"--slice {args.slice}")
        raise SystemExit(1)

    print(f"[oracle] slice={args.slice} csv_dir={csv_dir} "
          f"k_store={args.k_store} dry_run={args.dry_run}")

    events = load_events(csv_dir)

    # Correctness invariant: print event count for checkpoint
    print(f"[oracle] total events = {len(events):,}")

    n = build_oracle(events, args.slice, args.k_store, args.dry_run)

    if args.dry_run:
        print(f"[oracle] dry-run complete — would write {n:,} rows (no Doris insert)")
    else:
        print(f"[oracle] wrote {n:,} rows to ufms.topk_oracle")


if __name__ == "__main__":
    main()
