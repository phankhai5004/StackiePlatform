"""
Simulate streaming top-K pipeline using PySpark batch + Python for loop.
No Kafka, no Structured Streaming overhead. Runs in ~2 minutes.

Steps:
  1. PySpark reads gps_raw via Doris catalog, computes h3_cell
  2. Collects to driver, for-loop simulates sliding-window sketch updates
  3. Results written to ufms.topk_cells via Spark-Doris connector (df.write)
  4. Accuracy computed vs ufms.topk_oracle (also read via Spark catalog)

Usage:
    uv run python simulate_streaming.py [--slice small] [--k 10] [--verbose]
    uv run python simulate_streaming.py --no-doris   # skip writing, just print
"""
import argparse
import sys
import time
from collections import defaultdict
from datetime import datetime, timezone

sys.path.insert(0, ".")

from stackie.common import (
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    H3_RESOLUTION, SLICES, get_windows, geo_to_h3, ts_to_dt,
)
from stackie.sketches import make_sketch

ALGOS = ["exact", "ss", "mg", "cms", "lc"]



# ── Step 1: load events via pymysql (fast — no Spark JVM startup) ─────────────

def load_events(start_date: str, end_date: str, vehicle_limit: int | None) -> list:
    """Read gps_raw via pymysql, compute h3_cell on driver. Returns list of (t, cell)."""
    import pymysql
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT,
                           user=DORIS_USER, password=DORIS_PASS,
                           database="stackie",
                           cursorclass=pymysql.cursors.SSCursor)
    events = []
    with conn.cursor() as cur:
        if vehicle_limit:
            cur.execute(
                "SELECT datetime, x, y FROM gps_raw "
                "WHERE event_date BETWEEN %s AND %s "
                "  AND vehicle IN ("
                "    SELECT DISTINCT vehicle FROM gps_raw "
                "    WHERE event_date BETWEEN %s AND %s LIMIT %s"
                "  ) ORDER BY datetime",
                (start_date, end_date, start_date, end_date, vehicle_limit),
            )
        else:
            cur.execute(
                "SELECT datetime, x, y FROM gps_raw "
                "WHERE event_date BETWEEN %s AND %s ORDER BY datetime",
                (start_date, end_date),
            )
        for t, x, y in cur:
            cell = geo_to_h3(float(y or 0), float(x or 0))
            events.append({"t": int(t), "h3_cell": cell})
    conn.close()
    return events


# ── Step 2: for-loop simulation ───────────────────────────────────────────────

def simulate(events: list, k: int) -> dict:
    """
    For each event: update sketch for all 30 overlapping windows.
    Emit window when watermark passes its close time.
    Returns {algo: {window_end_epoch: [(cell, count), ...]}}
    """
    window_sketches = {algo: defaultdict(lambda a=algo: make_sketch(a, k))
                       for algo in ALGOS}
    completed = {algo: {} for algo in ALGOS}
    emitted: set = set()
    max_t = 0

    print(f"[sim] processing {len(events):,} events…")
    t0 = time.time()

    for i, row in enumerate(events):
        t = int(row["t"])
        cell = row["h3_cell"] or "unknown"
        if t > max_t:
            max_t = t

        for ws, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
            for algo in ALGOS:
                window_sketches[algo][we].update(cell)

        # Emit windows watermark has passed
        watermark_t = max_t - WATERMARK_S
        for algo in ALGOS:
            for we in sorted(window_sketches[algo]):
                if we <= watermark_t and (algo, we) not in emitted:
                    completed[algo][we] = window_sketches[algo].pop(we).topk(k)
                    emitted.add((algo, we))

        if (i + 1) % 20_000 == 0:
            rps = (i + 1) / (time.time() - t0)
            print(f"[sim]   {i+1:,}/{len(events):,}  "
                  f"rps={rps:,.0f}  active={len(window_sketches['ss'])}  "
                  f"emitted={len(emitted)//len(ALGOS)}")

    # Flush remaining open windows
    for algo in ALGOS:
        for we, sk in window_sketches[algo].items():
            if (algo, we) not in emitted:
                completed[algo][we] = sk.topk(k)

    print(f"[sim] done in {time.time()-t0:.1f}s — "
          f"{len(completed['exact'])} windows × {len(ALGOS)} algos")
    return completed


# ── Step 3: write via Spark-Doris connector ───────────────────────────────────

def write_results(completed: dict, run_id: str, k: int) -> None:
    emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows = []
    for algo, windows in completed.items():
        for we, topk in windows.items():
            for rank, (cell, cnt) in enumerate(topk, 1):
                rows.append({
                    "window_end": ts_to_dt(we), "engine": "sim",
                    "algo": algo, "run_id": run_id, "rank": rank,
                    "cell_id": cell, "approx_cnt": int(cnt), "emit_t": emit_dt,
                })
    from stackie.common import stream_load
    # Write in batches of 5000
    for i in range(0, len(rows), 5000):
        stream_load("topk_cells", rows[i:i+5000])
    print(f"[sim] {len(rows)} rows → ufms.topk_cells  run_id={run_id}")


# ── Step 4: accuracy vs oracle ────────────────────────────────────────────────

def compute_accuracy(completed: dict, k: int) -> dict:
    """Compare each algo against exact. exact always scores 1.0 (self-reference)."""
    oracle = completed["exact"]
    metrics = {}
    for algo in ALGOS:
        common = set(completed[algo]) & set(oracle)
        if not common:
            metrics[algo] = {"p_at_k": 0.0, "are": 0.0, "windows": 0}
            continue
        total_p = total_are = 0.0
        n_are = 0
        for we in common:
            pred  = {c for c, _ in completed[algo][we]}
            true  = {c for c, _ in oracle[we]}
            total_p += len(pred & true) / k
            true_dict = dict(oracle[we])
            for c, est in completed[algo][we]:
                if c in true_dict and true_dict[c] > 0:
                    total_are += abs(est - true_dict[c]) / true_dict[c]
                    n_are += 1
        metrics[algo] = {
            "p_at_k":  total_p / len(common),
            "are":     total_are / n_are if n_are else 0.0,
            "windows": len(common),
        }
    return metrics


def print_report(metrics: dict, completed: dict, k: int, verbose: bool) -> None:
    from tabulate import tabulate

    rows = [[a, f"{m['p_at_k']:.3f}", f"{m['are']:.4f}", m["windows"]]
            for a, m in metrics.items()]
    print("\n" + "=" * 58)
    print(f"  Accuracy vs exact baseline  (K={k})")
    print("=" * 58)
    print(tabulate(rows, headers=["algo", "P@K", "ARE", "windows"]))

    if verbose:
        oracle = completed["exact"]
        sample_we = sorted(oracle)[len(oracle) // 2]
        print(f"\n--- Sample window: {ts_to_dt(sample_we)} ---")
        comparison = []
        for rank, (cell, true_cnt) in enumerate(oracle[sample_we][:k], 1):
            row = [f"#{rank}", cell, true_cnt]
            for algo in ALGOS:
                approx = dict(completed[algo].get(sample_we, []))
                row.append(approx.get(cell, "—"))
            comparison.append(row)
        print(tabulate(comparison, headers=["rank", "cell", "true"] + ALGOS))


# ── Entry point ───────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--slice",    choices=list(SLICES), default="small")
    ap.add_argument("--k",        type=int, default=K)
    ap.add_argument("--run-id",   default=None)
    ap.add_argument("--vehicle-limit", type=int, default=None,
                    help="Override slice vehicle limit (None = use slice default)")
    ap.add_argument("--no-doris", action="store_true",
                    help="Skip writing results to Doris")
    ap.add_argument("--verbose",  action="store_true")
    args = ap.parse_args()

    start, end, vlim = SLICES[args.slice]
    if args.vehicle_limit is not None:
        vlim = args.vehicle_limit
    run_id = args.run_id or f"sim_{args.slice}_{int(time.time())}"
    print(f"[sim] slice={args.slice}  {start}→{end}  vlim={vlim}  K={args.k}  run_id={run_id}")

    print("[sim] loading events via pymysql (no Spark)…")
    t0 = time.time()
    events = load_events(start, end, vlim)
    print(f"[sim] loaded {len(events):,} events in {time.time()-t0:.1f}s")

    completed = simulate(events, args.k)

    if not args.no_doris:
        write_results(completed, run_id, args.k)

    metrics = compute_accuracy(completed, args.k)
    print_report(metrics, completed, args.k, args.verbose)


if __name__ == "__main__":
    main()
