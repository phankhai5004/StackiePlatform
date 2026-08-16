"""
Dask distributed micro-batch top-K (4th engine).

Distributed BATCH model: the medium slice (data/<slice>/part-*.csv) is processed
as a Dask task graph. Each CSV partition is a task on a worker that builds
per-window sketches over its rows; partial per-window sketches are then merged
(sketch.merge) across partitions and the top-K is emitted per window to Doris
`topk_cells` with engine='dask'. This contrasts a distributed *batch* task-graph
engine against the streaming engines (Spark SS, Flink DataStream) and the
single-process Python baseline. Reuses the same sketches/*.py — no reimplementation.

Modes:
  batch    — process the whole slice, emit all windows (accuracy + cost).
  realtime — micro-batch loop reading Kafka, emit closed windows (latency).

Usage:
  uv run python engines/dask/topk.py --algo ss --epsilon 0.01 --k 10 \
      --run-id dask001 --slice medium --scheduler stackie1:8786
"""
import argparse
import glob
import json
import os
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    get_windows, geo_to_h3, ts_to_dt, stream_load,
)
from stackie.sketches import make_sketch

DATA_DIR = Path(__file__).parent.parent.parent / "data"


# ── per-partition map: build window→sketch over a batch of rows ───────────────
# Driver reads the CSVs and ships rows to workers (the home dir is not shared
# across nodes), so the H3 + sketch compute distributes while I/O stays local.
def process_rows(rows, algo: str, epsilon: float, k: int,
                 window_size: int, slide: int):
    """Worker task: rows=[(t,x,y),...] -> ({(ws,we): sketch}, peak_state_bytes)."""
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
    from stackie.common import get_windows as _gw, geo_to_h3 as _h3
    from stackie.sketches import make_sketch as _mk

    sk_by_win = {}
    for (t, x, y) in rows:
        cell = _h3(y, x)
        for ws, we in _gw(t, window_size, slide):
            key = (ws, we)
            sk = sk_by_win.get(key)
            if sk is None:
                sk = _mk(algo, k, epsilon)
                sk_by_win[key] = sk
            sk.update(cell)
    state_bytes = sum(len(sk.to_bytes()) for sk in sk_by_win.values())
    return sk_by_win, state_bytes


def _read_csv_rows(path: str):
    """Driver-side: CSV -> list of (event_t, x, y)."""
    import csv as _csv
    out = []
    with open(path, newline="") as fh:
        for r in _csv.DictReader(fh):
            try:
                out.append((int(float(r["datetime"])), float(r["x"]), float(r["y"])))
            except (KeyError, ValueError, TypeError):
                continue
    return out


def merge_into(global_win: dict, part: dict) -> None:
    """Merge a partition's window→sketch map into the running global map."""
    for key, sk in part.items():
        cur = global_win.get(key)
        global_win[key] = sk if cur is None else cur.merge(sk)


def run_batch(algo, epsilon, k, run_id, slice_name, scheduler):
    from dask.distributed import Client
    files = sorted(glob.glob(str(DATA_DIR / slice_name / "part-*.csv")))
    if not files:
        print(f"[dask] no CSV parts under {DATA_DIR/slice_name}", file=sys.stderr)
        sys.exit(2)

    client = Client(scheduler) if scheduler else Client(processes=True)
    print(f"[dask] {client} algo={algo} ε={epsilon} K={k} files={len(files)} "
          f"run_id={run_id}")
    t0 = time.time()

    futures = [client.submit(process_rows, _read_csv_rows(f), algo, epsilon, k,
                             WINDOW_SIZE_S, SLIDE_SIZE_S, pure=False)
               for f in files]

    global_win, peak_state = {}, 0
    for fut in futures:                      # gather + merge as they finish
        part, sbytes = fut.result()
        merge_into(global_win, part)
        peak_state = max(peak_state, sbytes)

    t_compute = time.time() - t0
    print(f"[dask] computed {len(global_win)} windows in {t_compute:.1f}s")

    # Emit top-K per window. Batch: no streaming hop → latency_ms = NULL.
    emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    rows, n_win = [], 0
    for (ws, we), sk in sorted(global_win.items()):
        for rank, (cell, cnt) in enumerate(sk.topk(k), 1):
            rows.append({
                "window_end": ts_to_dt(we), "engine": "dask", "algo": algo,
                "run_id": run_id, "rank": rank, "cell_id": cell,
                "approx_cnt": int(cnt), "emit_t": emit_dt, "latency_ms": None,
            })
        n_win += 1
        if len(rows) >= 5000:
            stream_load("topk_cells", rows); rows = []
    if rows:
        stream_load("topk_cells", rows)

    elapsed = time.time() - t0
    client.close()
    with open(f"/tmp/state_mb_{run_id}.txt", "w") as f:
        f.write(f"{peak_state/(1024*1024):.6f}\n")
    print(f"[dask] DONE {n_win} windows emitted, {elapsed:.1f}s, "
          f"peak_state_mb={peak_state/(1024*1024):.3f}")


# ── realtime micro-batch (Kafka) for latency ──────────────────────────────────
_running = True
def _sig(*_):
    global _running; _running = False
    print("\n[dask] stopping…")


def run_realtime(algo, epsilon, k, run_id, scheduler, emit_interval_s):
    """Micro-batch loop: poll Kafka, distribute the batch's window updates across
    Dask workers, merge into driver state, emit closed windows with e2e latency."""
    from dask.distributed import Client
    from confluent_kafka import Consumer, TopicPartition as TP

    client = Client(scheduler) if scheduler else Client(processes=True)
    signal.signal(signal.SIGINT, _sig); signal.signal(signal.SIGTERM, _sig)

    consumer = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP,
                         "group.id": f"topk-dask-{run_id}",
                         "auto.offset.reset": "latest", "enable.auto.commit": True})
    meta = consumer.list_topics(KAFKA_TOPIC, timeout=30)
    assigned = []
    for p in meta.topics[KAFKA_TOPIC].partitions:
        try:
            _, hi = consumer.get_watermark_offsets(TP(KAFKA_TOPIC, p), timeout=30)
        except Exception:
            hi = 0
        assigned.append(TP(KAFKA_TOPIC, p, hi))
    consumer.assign(assigned)
    print(f"[dask-rt] assigned {len(assigned)} partitions at latest")

    global_win, win_max_emit, max_event_t = {}, {}, 0
    n_events, n_emit, peak_state = 0, 0, 0
    t_start = t_last = time.time()

    def map_batch(events, algo, epsilon, k, ws_, sl_):
        sys.path.insert(0, str(Path(__file__).parent.parent.parent))
        from stackie.common import get_windows as _gw, geo_to_h3 as _h3
        from stackie.sketches import make_sketch as _mk
        local = {}
        for (t, x, y) in events:
            cell = _h3(y, x)
            for w in _gw(t, ws_, sl_):
                sk = local.get(w)
                if sk is None:
                    sk = _mk(algo, k, epsilon); local[w] = sk
                sk.update(cell)
        return local

    while _running:
        msgs = consumer.consume(num_messages=2000, timeout=0.2)
        batch = []
        for m in msgs:
            if m.error():
                continue
            try:
                ev = json.loads(m.value())
            except Exception:
                continue
            t = int(ev.get("event_t", 0)); et = float(ev.get("emit_t", 0))
            batch.append((t, float(ev.get("x", 0)), float(ev.get("y", 0))))
            if t > max_event_t:
                max_event_t = t
            for w in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                if et > win_max_emit.get(w, 0.0):
                    win_max_emit[w] = et
            n_events += 1
        if batch:
            fut = client.submit(map_batch, batch, algo, epsilon, k,
                                WINDOW_SIZE_S, SLIDE_SIZE_S, pure=False)
            merge_into(global_win, fut.result())

        now = time.time()
        if now - t_last >= emit_interval_s and max_event_t > 0:
            wm = max_event_t - WATERMARK_S
            to_emit = sorted([w for w in global_win if w[1] <= wm])
            if to_emit:
                rows, now_ms = [], time.time() * 1000.0
                edt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                for (ws, we) in to_emit:
                    sk = global_win.pop((ws, we))
                    me = win_max_emit.pop((ws, we), 0.0)
                    lat = round(now_ms - me * 1000.0, 1) if me > 0 else None
                    for rank, (cell, cnt) in enumerate(sk.topk(k), 1):
                        rows.append({"window_end": ts_to_dt(we), "engine": "dask",
                                     "algo": algo, "run_id": run_id, "rank": rank,
                                     "cell_id": cell, "approx_cnt": int(cnt),
                                     "emit_t": edt, "latency_ms": lat})
                if rows:
                    stream_load("topk_cells", rows); n_emit += len(to_emit)
            peak_state = max(peak_state, sum(len(s.to_bytes()) for s in global_win.values()))
            t_last = now

    consumer.close(); client.close()
    with open(f"/tmp/state_mb_{run_id}.txt", "w") as f:
        f.write(f"{peak_state/(1024*1024):.6f}\n")
    print(f"[dask-rt] {n_events:,} events, {n_emit} windows emitted")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--algo", default="ss", choices=["ss", "mg", "cms", "lc", "exact"])
    ap.add_argument("--epsilon", type=float, default=0.01)
    ap.add_argument("--k", type=int, default=K)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--slice", default="medium")
    ap.add_argument("--scheduler", default=os.environ.get("DASK_SCHEDULER", ""))
    ap.add_argument("--mode", default="batch", choices=["batch", "realtime"])
    ap.add_argument("--emit-interval", type=float, default=5.0)
    a = ap.parse_args()
    sched = a.scheduler or None
    if a.mode == "batch":
        run_batch(a.algo, a.epsilon, a.k, a.run_id, a.slice, sched)
    else:
        run_realtime(a.algo, a.epsilon, a.k, a.run_id, sched, a.emit_interval)


if __name__ == "__main__":
    main()
