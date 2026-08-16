"""
Python + confluent-kafka baseline top-K consumer.
Single process on stackie1. No distributed state.
This establishes the ceiling: max throughput before this design breaks.

Usage:
    uv run python engines/python/topk.py --algo ss --epsilon 0.01 --k 10 --run-id run001
    uv run python engines/python/topk.py --algo exact --run-id oracle_py
"""
import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from confluent_kafka import Consumer, KafkaException

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S, K,
    get_windows, geo_to_h3, ts_to_dt, stream_load,
)
from stackie.sketches import make_sketch

_running = True


def _sig(signum, frame):
    global _running
    _running = False
    print("\n[baseline] stopping…")


def run(algo: str, epsilon: float, k: int, run_id: str,
        topic: str, emit_interval_s: float) -> None:
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    from confluent_kafka import TopicPartition as _TP

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"topk-python-{run_id}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })

    # Explicitly assign partitions at current end-offsets so the consumer
    # reads only events produced AFTER this point (avoids librdkafka's
    # delayed auto.offset.reset assignment that can miss latest).
    _meta = consumer.list_topics(topic, timeout=30)
    _parts = list(_meta.topics[topic].partitions.keys())
    _assigned = []
    for _p in _parts:
        # Retry up to 5 times with 30s timeout each (broker slow after wipe)
        for _attempt in range(5):
            try:
                _lo, _hi = consumer.get_watermark_offsets(_TP(topic, _p), timeout=30)
                break
            except Exception:
                import time as _t; _t.sleep(3)
        else:
            _hi = 0  # fallback: start from beginning of partition
        _assigned.append(_TP(topic, _p, _hi))  # start from current end
    consumer.assign(_assigned)
    print(f"[baseline] assigned {len(_assigned)} partitions at latest offsets")

    # window_key (ws, we) → sketch
    window_sketches: dict = {}
    window_max_emit: dict = {}   # window_key → max producer emit_t (s) seen, for e2e latency
    window_emitted: set = set()  # closed+emitted windows: drop late stragglers
    max_event_t: int = 0
    n_events = 0
    n_emit = 0
    max_state_bytes = 0   # peak live sketch footprint (Σ pickle bytes over active windows)
    t_start = time.time()
    t_last_emit = t_start
    t_last_status = t_start

    print(f"[baseline] algo={algo} ε={epsilon} K={k} run_id={run_id} topic={topic}")

    while _running:
        msgs = consumer.consume(num_messages=500, timeout=0.1)
        for msg in msgs:
            if msg.error():
                raise KafkaException(msg.error())
            try:
                event = json.loads(msg.value())
            except Exception:
                continue

            t = int(event.get("event_t", 0))
            et = float(event.get("emit_t", 0))   # producer wall-clock ingest time (s)
            x = float(event.get("x", 0))
            y = float(event.get("y", 0))
            cell = geo_to_h3(y, x)

            if t > max_event_t:
                max_event_t = t

            for ws, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                key = (ws, we)
                # Already emitted in a prior flush: a late straggler would
                # recreate the state with only itself and overwrite the good rows
                # via the topk_cells UNIQUE KEY. Drop it (past-watermark late).
                if key in window_emitted:
                    continue
                if key not in window_sketches:
                    window_sketches[key] = make_sketch(algo, k, epsilon)
                sk = window_sketches[key]
                sk.update(cell)
                if et > window_max_emit.get(key, 0.0):
                    window_max_emit[key] = et
            n_events += 1

        # Emit completed windows (watermark passed their close time)
        now = time.time()
        if now - t_last_emit >= emit_interval_s and max_event_t > 0:
            watermark_t = max_event_t - WATERMARK_S
            to_emit = sorted(
                [(ws, we) for (ws, we) in window_sketches if we <= watermark_t]
            )
            if to_emit:
                rows = []
                emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                now_ms = time.time() * 1000.0
                for ws, we in to_emit:
                    sk = window_sketches.pop((ws, we))
                    window_emitted.add((ws, we))
                    # e2e latency = sink wall-clock − latest producer ingest time in window
                    max_emit = window_max_emit.pop((ws, we), 0.0)
                    lat_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit > 0 else None
                    for rank, (cell, cnt) in enumerate(sk.topk(k), 1):
                        rows.append({
                            "window_end": ts_to_dt(we),
                            "engine":     "python",
                            "algo":       algo,
                            "run_id":     run_id,
                            "rank":       rank,
                            "cell_id":    cell,
                            "approx_cnt": int(cnt),
                            "emit_t":     emit_dt,
                            "latency_ms": lat_ms,
                        })
                if rows:
                    stream_load("topk_cells", rows)
                    n_emit += len(to_emit)
            t_last_emit = now

        # Status line + sketch-state sampling
        if now - t_last_status >= 10:
            rps = n_events / max(1, now - t_start)
            state_bytes = sum(len(sk.to_bytes()) for sk in window_sketches.values())
            if state_bytes > max_state_bytes:
                max_state_bytes = state_bytes
            print(f"[baseline] events={n_events:,}  rps={rps:,.0f}  "
                  f"active_windows={len(window_sketches)}  emitted={n_emit}  "
                  f"state_kb={state_bytes/1024:.0f}  max_event_t={max_event_t}")
            t_last_status = now

    consumer.close()
    elapsed = time.time() - t_start
    # Persist peak sketch state (MB) for the harness to fold into bench_results.
    try:
        with open(f"/tmp/state_mb_{run_id}.txt", "w") as _f:
            _f.write(f"{max_state_bytes / (1024*1024):.6f}\n")
    except Exception:
        pass
    print(f"[baseline] total: {n_events:,} events in {elapsed:.1f}s "
          f"({n_events/elapsed:,.0f} rps), {n_emit} windows emitted, "
          f"peak_state_mb={max_state_bytes/(1024*1024):.3f}")


def main():
    ap = argparse.ArgumentParser(description="Python baseline top-K consumer")
    ap.add_argument("--algo", default="ss", choices=["ss", "mg", "cms", "lc", "exact"])
    ap.add_argument("--epsilon", type=float, default=0.01)
    ap.add_argument("--k", type=int, default=K)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--emit-interval", type=float, default=10.0,
                    help="Seconds between window-close checks")
    args = ap.parse_args()

    run(args.algo, args.epsilon, args.k, args.run_id, args.topic, args.emit_interval)


if __name__ == "__main__":
    main()
