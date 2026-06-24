"""
Python + confluent-kafka baseline online speed-anomaly consumer.
Single process on stackie1. No distributed state. Sibling of engines/python/topk.py;
establishes the throughput ceiling for the anomaly axis.

Per-window (sum, count) of speed per H3 cell; one persistent online detector per cell.
When a window closes (watermark passed), each cell's mean speed becomes one new
observation for that cell's detector (score past-only, then learn). Output ->
ufms.cell_anomalies.

Usage:
    uv run python engines/python/anomaly.py --detector ewma_z --run-id py_ewma_001
"""
import argparse
import json
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from confluent_kafka import Consumer, KafkaException

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    WINDOW_SIZE_S, SLIDE_SIZE_S, WATERMARK_S,
    get_windows, geo_to_h3, ts_to_dt, stream_load,
)
from stackie.detectors import make_detector

DETECTORS = ["ewma_z", "welford_z", "hst", "pagehinkley",
             "adwin", "holt_winters", "quantile", "loda"]
_running = True


def _sig(signum, frame):
    global _running
    _running = False
    print("\n[baseline] stopping…")


def detector_kwargs(detector: str, threshold):
    if threshold is None:
        return {}
    return {"lam": threshold} if detector == "pagehinkley" else {"threshold": threshold}


def run(detector: str, threshold, run_id: str, topic: str,
        emit_interval_s: float, min_count: int) -> None:
    signal.signal(signal.SIGINT, _sig)
    signal.signal(signal.SIGTERM, _sig)

    from confluent_kafka import TopicPartition as _TP

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": f"anomaly-python-{run_id}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": True,
    })

    # Assign partitions at current end-offsets (read only events produced after now).
    _meta = consumer.list_topics(topic, timeout=30)
    _parts = list(_meta.topics[topic].partitions.keys())
    _assigned = []
    for _p in _parts:
        for _attempt in range(5):
            try:
                _lo, _hi = consumer.get_watermark_offsets(_TP(topic, _p), timeout=30)
                break
            except Exception:
                import time as _t; _t.sleep(3)
        else:
            _hi = 0
        _assigned.append(_TP(topic, _p, _hi))
    consumer.assign(_assigned)
    print(f"[baseline] assigned {len(_assigned)} partitions at latest offsets")

    kw = detector_kwargs(detector, threshold)

    window_cells: dict = {}      # (ws, we) -> {cell: [speed_sum, count]}
    window_max_emit: dict = {}   # (ws, we) -> max producer emit_t (s)
    window_emitted: set = set()
    detectors: dict = {}         # cell -> detector (persists across windows)
    max_event_t = 0
    n_events = 0
    n_emit = 0
    t_start = time.time()
    t_last_emit = t_start
    t_last_status = t_start

    print(f"[baseline] detector={detector} run_id={run_id} topic={topic}")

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
            sp = event.get("speed")
            if sp is None:
                continue
            sp = float(sp)
            et = float(event.get("emit_t", 0))
            x = float(event.get("x", 0))
            y = float(event.get("y", 0))
            cell = geo_to_h3(y, x)

            if t > max_event_t:
                max_event_t = t

            for ws, we in get_windows(t, WINDOW_SIZE_S, SLIDE_SIZE_S):
                key = (ws, we)
                if key in window_emitted:
                    continue
                cells = window_cells.setdefault(key, {})
                acc = cells.get(cell)
                if acc is None:
                    cells[cell] = [sp, 1]
                else:
                    acc[0] += sp
                    acc[1] += 1
                if et > window_max_emit.get(key, 0.0):
                    window_max_emit[key] = et
            n_events += 1

        now = time.time()
        if now - t_last_emit >= emit_interval_s and max_event_t > 0:
            watermark_t = max_event_t - WATERMARK_S
            to_emit = sorted([(ws, we) for (ws, we) in window_cells if we <= watermark_t])
            if to_emit:
                rows = []
                emit_dt = datetime.now(tz=timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
                now_ms = time.time() * 1000.0
                for ws, we in to_emit:
                    cells = window_cells.pop((ws, we))
                    window_emitted.add((ws, we))
                    max_emit = window_max_emit.pop((ws, we), 0.0)
                    lat_ms = round(now_ms - max_emit * 1000.0, 1) if max_emit > 0 else None
                    we_dt = ts_to_dt(we)
                    for cell, (s_sum, s_cnt) in cells.items():
                        if s_cnt < min_count:
                            continue
                        mean = s_sum / s_cnt
                        det = detectors.get(cell)
                        if det is None:
                            det = detectors[cell] = make_detector(detector, **kw)
                        score = det.score(mean)
                        flag = det.is_anomaly(mean)
                        det.update(mean)
                        rows.append({
                            "window_end": we_dt,
                            "engine":     "python",
                            "detector":   detector,
                            "run_id":     run_id,
                            "cell_id":    cell,
                            "mean_speed": round(mean, 3),
                            "score":      round(float(score), 5),
                            "is_anomaly": bool(flag),
                            "emit_t":     emit_dt,
                            "latency_ms": lat_ms,
                        })
                if rows:
                    stream_load("cell_anomalies", rows)
                    n_emit += len(to_emit)
            t_last_emit = now

        if now - t_last_status >= 10:
            rps = n_events / max(1, now - t_start)
            print(f"[baseline] events={n_events:,}  rps={rps:,.0f}  "
                  f"active_windows={len(window_cells)}  cells_tracked={len(detectors)}  "
                  f"emitted={n_emit}  max_event_t={max_event_t}")
            t_last_status = now

    consumer.close()
    elapsed = time.time() - t_start
    print(f"[baseline] total: {n_events:,} events in {elapsed:.1f}s "
          f"({n_events/elapsed:,.0f} rps), {n_emit} windows emitted, "
          f"cells_tracked={len(detectors)}")


def main():
    ap = argparse.ArgumentParser(description="Python baseline speed-anomaly consumer")
    ap.add_argument("--detector", default="ewma_z", choices=DETECTORS)
    ap.add_argument("--threshold", type=float, default=None)
    ap.add_argument("--run-id", required=True)
    ap.add_argument("--topic", default=KAFKA_TOPIC)
    ap.add_argument("--emit-interval", type=float, default=10.0,
                    help="Seconds between window-close checks")
    ap.add_argument("--min-count", type=int, default=5,
                    help="min events for a cell in a window before it is scored")
    args = ap.parse_args()

    run(args.detector, args.threshold, args.run_id, args.topic,
        args.emit_interval, args.min_count)


if __name__ == "__main__":
    main()
