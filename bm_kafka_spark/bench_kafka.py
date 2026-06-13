"""
Part 1 — Kafka Cluster Benchmark.

Covers all metrics from benchmark_kafka_spark_plan.md Part 1:
  - Throughput: msg/s, MB/s produced and consumed
  - Latency: p50/p95/p99/p999 end-to-end (emit_t embedded in payload)
  - Consumer lag (kafka-consumer-groups.sh polling in background)
  - Broker health: under-replicated partitions, ISR shrinks
  - kafka-producer-perf-test.sh baseline

Results saved to: results/kafka/<run_id>.csv and results/kafka/<run_id>_perf.txt

Usage:
    # Quick baseline with built-in perf tool (no Doris needed)
    uv run python bm_kafka_spark/bench_kafka.py --mode perf \
        --msgs 500000 --msg-size 512 --rate 10000 --run-id kf_baseline_001

    # Realistic load from Doris small slice (5 vehicles)
    uv run python bm_kafka_spark/bench_kafka.py --mode realistic \
        --slice small --rate 3000 --duration 60 --run-id kf_small_001

    # Full sweep: small → medium at 1000, 3000, 10000 rps
    uv run python bm_kafka_spark/bench_kafka.py --mode sweep \
        --run-id kf_sweep_001
"""
import argparse
import csv
import json
import os
import subprocess
import sys
import time
import threading
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
    SLICES,
)

KAFKA_BIN = "/opt/kafka/bin"
RESULTS_DIR = Path(__file__).parent.parent / "results" / "kafka"
RESULTS_DIR.mkdir(parents=True, exist_ok=True)


# ── Cluster health ─────────────────────────────────────────────────────────────

def get_under_replicated() -> int:
    try:
        out = subprocess.check_output(
            [f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
             "--describe", "--topic", KAFKA_TOPIC,
             "--under-replicated-partitions"],
            stderr=subprocess.DEVNULL, timeout=10, text=True,
        )
        return len([l for l in out.strip().split("\n") if l.strip()])
    except Exception:
        return -1


def get_consumer_lag(group: str) -> int:
    try:
        out = subprocess.check_output(
            [f"{KAFKA_BIN}/kafka-consumer-groups.sh",
             "--bootstrap-server", KAFKA_BOOTSTRAP,
             "--describe", "--group", group],
            stderr=subprocess.DEVNULL, timeout=10, text=True,
        )
        total_lag = 0
        for line in out.strip().split("\n")[1:]:
            parts = line.split()
            if len(parts) >= 6:
                try:
                    total_lag += int(parts[5])
                except ValueError:
                    pass
        return total_lag
    except Exception:
        return -1


# ── Lag monitor thread ────────────────────────────────────────────────────────

class LagMonitor(threading.Thread):
    def __init__(self, group: str, interval_s: float = 5.0):
        super().__init__(daemon=True)
        self.group = group
        self.interval = interval_s
        self.samples: list[tuple[float, int]] = []
        self._stop = threading.Event()

    def run(self):
        while not self._stop.is_set():
            lag = get_consumer_lag(self.group)
            self.samples.append((time.time(), lag))
            self._stop.wait(self.interval)

    def stop(self):
        self._stop.set()

    def max_lag(self) -> int:
        vals = [v for _, v in self.samples if v >= 0]
        return max(vals) if vals else -1

    def steady_state_lag(self) -> int:
        # Average of last 25% samples
        vals = [v for _, v in self.samples if v >= 0]
        if not vals:
            return -1
        tail = vals[len(vals)*3//4:]
        return int(sum(tail) / len(tail)) if tail else vals[-1]


# ── Mode 1: kafka-producer-perf-test.sh baseline ────────────────────────────

def run_perf_baseline(run_id: str, n_msgs: int, msg_size: int,
                      rate: int, acks: str = "1",
                      compression: str = "zstd") -> dict:
    print(f"\n[perf-test] msgs={n_msgs:,} size={msg_size}B rate={rate} "
          f"acks={acks} compression={compression}")

    # kafka-producer-perf-test uses -1 for unlimited throughput
    throughput = str(rate) if rate > 0 else "-1"

    cmd = [
        f"{KAFKA_BIN}/kafka-producer-perf-test.sh",
        "--topic", KAFKA_TOPIC,
        "--num-records", str(n_msgs),
        "--record-size", str(msg_size),
        "--throughput", throughput,
        "--producer-props",
        f"bootstrap.servers={KAFKA_BOOTSTRAP}",
        f"acks={acks}",
        f"compression.type={compression}",
        "linger.ms=20",
        "batch.size=131072",
    ]

    t0 = time.time()
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    elapsed = time.time() - t0

    # Parse: "500000 records sent, 99832.010 records/sec (10.67 MB/sec),
    #         1.55 ms avg latency, 308.00 ms max latency,
    #         1 ms 50th, 2 ms 95th, 7 ms 99th, 308 ms 99.9th"
    result = {"run_id": run_id, "mode": "perf", "acks": acks,
              "compression": compression,
              "n_msgs": n_msgs, "msg_size": msg_size, "target_rate": rate,
              "elapsed_s": round(elapsed, 2)}

    output = proc.stdout + proc.stderr
    for line in output.split("\n"):
        if "records sent" in line:
            parts = line.strip().split(",")
            try:
                result["actual_rps"]    = float(parts[1].strip().split()[0])
                result["actual_mbps"]   = float(parts[1].strip().split("(")[1].split()[0])
                result["lat_avg_ms"]    = float(parts[2].strip().split()[0])
                result["lat_max_ms"]    = float(parts[3].strip().split()[0])
                result["lat_p50_ms"]    = float(parts[4].strip().split()[0])
                result["lat_p95_ms"]    = float(parts[5].strip().split()[0])
                result["lat_p99_ms"]    = float(parts[6].strip().split()[0])
                result["lat_p999_ms"]   = float(parts[7].strip().split()[0])
            except (IndexError, ValueError):
                pass

    result["under_replicated"] = get_under_replicated()
    result["raw_output"] = output[-2000:]  # last 2k chars

    txt_file = RESULTS_DIR / f"{run_id}_perf.txt"
    txt_file.write_text(output)
    print(f"    rps={result.get('actual_rps','?')} MB/s={result.get('actual_mbps','?')} "
          f"p50={result.get('lat_p50_ms','?')}ms p99={result.get('lat_p99_ms','?')}ms "
          f"under_rep={result.get('under_replicated')}")
    return result


# ── Mode 2: realistic producer — CSV or Doris ────────────────────────────────

def stream_events_from_csv(csv_dir: Path):
    """Generator: reads pre-exported partition CSV files round-robin.

    Round-robin across partition files simulates mixed vehicle traffic
    rather than one vehicle's full history followed by another's.
    """
    import csv as _csv
    part_files = sorted(csv_dir.glob("part-*.csv"))
    if not part_files:
        raise FileNotFoundError(f"No part-*.csv in {csv_dir}")
    handles = [open(p, newline="") for p in part_files]
    readers = [_csv.DictReader(h) for h in handles]
    active = list(range(len(readers)))
    iters = [iter(r) for r in readers]
    try:
        while active:
            exhausted = []
            for idx in active:
                row = next(iters[idx], None)
                if row is None:
                    exhausted.append(idx)
                    continue
                yield (
                    row["vehicle"],
                    row["datetime"],
                    row["x"],
                    row["y"],
                    row["speed"],
                    row["heading"],
                )
            for idx in exhausted:
                active.remove(idx)
    finally:
        for h in handles:
            h.close()


def stream_events_from_doris(start_date: str, end_date: str, vehicle_limit,
                              max_rows: int = 0):
    """Generator: streams rows from Doris without loading all into memory.

    max_rows=0 means no hard row cap (rely on duration-based stop in caller).
    ORDER BY omitted for large/unfiltered queries to avoid Doris sort memory pressure.
    """
    import pymysql
    db = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="stackie",
        cursorclass=pymysql.cursors.SSCursor,
        read_timeout=7200,
    )
    try:
        with db.cursor() as cur:
            if vehicle_limit is None:
                # Full scan — no ORDER BY (avoids Doris sort spill OOM on 200M+ rows)
                limit_clause = f"LIMIT {max_rows}" if max_rows > 0 else ""
                cur.execute(
                    "SELECT vehicle, datetime, x, y, speed, heading "
                    "FROM stackie.gps_raw "
                    f"WHERE event_date BETWEEN %s AND %s {limit_clause}",
                    (start_date, end_date),
                )
            else:
                cur.execute(
                    "SELECT vehicle, datetime, x, y, speed, heading "
                    "FROM stackie.gps_raw "
                    "WHERE event_date BETWEEN %s AND %s "
                    "  AND vehicle IN ("
                    "    SELECT DISTINCT vehicle FROM stackie.gps_raw "
                    "    WHERE event_date BETWEEN %s AND %s LIMIT %s"
                    "  ) ORDER BY datetime",
                    (start_date, end_date, start_date, end_date, vehicle_limit),
                )
            for row in cur:
                yield row
    finally:
        db.close()


def run_realistic(run_id: str, start_date: str, end_date: str,
                  vehicle_limit, rate_rps: int,
                  duration_s: int = 120, group: str = "bm-realistic",
                  max_rows: int = 0, slice_name: str = "") -> dict:
    from confluent_kafka import Consumer

    csv_dir = Path(__file__).parent.parent / "data" / slice_name if slice_name else None
    use_csv = csv_dir is not None and (csv_dir / "manifest.json").exists()

    print(f"\n[realistic] dates={start_date}..{end_date} vehicles={vehicle_limit} "
          f"rate={rate_rps} duration={duration_s}s "
          f"source={'CSV '+str(csv_dir) if use_csv else 'Doris SSCursor'}")

    lag_mon = LagMonitor(group, interval_s=5)
    lag_mon.start()

    _latencies: list[float] = []
    _consumed = [0]
    _bytes = [0]
    _running = [True]

    def _consumer_thread():
        c = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"{group}-lat",
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        })
        c.subscribe([KAFKA_TOPIC])
        while _running[0]:
            msg = c.poll(0.5)
            if msg is None or msg.error():
                continue
            try:
                _consumed[0] += 1
                _bytes[0] += len(msg.value())
                d = json.loads(msg.value())
                if "emit_t" in d:
                    _latencies.append((time.time() - d["emit_t"]) * 1000)
            except Exception:
                pass
        c.close()

    if use_csv:
        # ── CSV mode: multi-threaded subprocess producer ───────────────────────
        # Consumer starts first to capture all messages from latest offset
        lat_thread = threading.Thread(target=_consumer_thread, daemon=True)
        lat_thread.start()
        time.sleep(2)  # consumer subscription warm-up

        producer_py = str(Path(__file__).parent.parent / "producer" / "producer.py")
        cmd = [sys.executable, producer_py,
               "--csv-dir", str(csv_dir),
               "--rate-rps", str(rate_rps)]
        prod_proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                     stderr=subprocess.STDOUT, text=True)

        t0 = time.time()
        deadline = t0 + duration_s

        # Monitor producer + print health every 10s
        last_print = t0
        while time.time() < deadline:
            if prod_proc.poll() is not None:
                break  # producer exhausted dataset
            now = time.time()
            if now - last_print >= 10:
                elapsed = now - t0
                print(f"  t={elapsed:.0f}s consumed={_consumed[0]:,} "
                      f"lag={get_consumer_lag(group)} under_rep={get_under_replicated()}")
                last_print = now
            time.sleep(0.5)

        if prod_proc.poll() is None:
            prod_proc.terminate()
            prod_proc.wait(timeout=5)

        total_elapsed = time.time() - t0
        _running[0] = False
        lat_thread.join(timeout=5)
        lag_mon.stop()

        produced = _consumed[0]
        errors = 0
        actual_mbps = round(_bytes[0] / max(total_elapsed, 1) / 1e6, 3)

    else:
        # ── Doris legacy mode: single-threaded produce loop ───────────────────
        from confluent_kafka import Producer as _Producer
        prod = _Producer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "compression.type": "zstd",
            "linger.ms": 20,
            "batch.size": 131072,
            "queue.buffering.max.messages": 500_000,
        })
        delivered = {"ok": 0, "err": 0, "bytes": 0}

        def cb(err, msg):
            if err:
                delivered["err"] += 1
            else:
                delivered["ok"] += 1
                delivered["bytes"] += len(msg.value())

        lat_thread = threading.Thread(target=_consumer_thread, daemon=True)
        lat_thread.start()

        t0 = time.time()
        deadline = t0 + duration_s if duration_s > 0 else float("inf")

        i = 0
        for row in stream_events_from_doris(start_date, end_date, vehicle_limit, max_rows):
            if time.time() >= deadline:
                break
            emit_t = time.time()
            msg = {
                "vehicle": row[0],
                "event_t": int(float(row[1])) // 1000,
                "emit_t":  emit_t,
                "x":       float(row[2] or 0),
                "y":       float(row[3] or 0),
                "speed":   float(row[4] or 0),
                "heading": int(float(row[5] or 0)),
                "seq":     i,
            }
            payload = json.dumps(msg).encode()
            prod.produce(KAFKA_TOPIC, value=payload,
                         key=row[0].encode(), callback=cb)
            if i % 5000 == 0:
                prod.poll(0)
            if rate_rps > 0 and i % 100 == 0:
                target = t0 + (i + 1) / rate_rps
                slack = target - time.time()
                if slack > 0:
                    time.sleep(slack)
            i += 1

        prod.flush(timeout=30)
        total_elapsed = time.time() - t0
        _running[0] = False
        lat_thread.join(timeout=5)
        lag_mon.stop()
        produced = delivered["ok"]
        errors = delivered["err"]
        actual_mbps = round(delivered["bytes"] / max(total_elapsed, 1) / 1e6, 3)

    final_lag = get_consumer_lag(group)
    under_rep = get_under_replicated()

    result = {
        "run_id":           run_id,
        "mode":             "realistic",
        "start_date":       start_date,
        "end_date":         end_date,
        "vehicle_limit":    vehicle_limit,
        "target_rate":      rate_rps,
        "duration_s":       duration_s,
        "elapsed_s":        round(total_elapsed, 2),
        "produced":         produced,
        "errors":           errors,
        "actual_rps":       round(produced / max(total_elapsed, 1), 1),
        "actual_mbps":      actual_mbps,
        "max_lag":          lag_mon.max_lag(),
        "steady_lag":       lag_mon.steady_state_lag(),
        "final_lag":        final_lag,
        "under_replicated": under_rep,
        "ts":               datetime.now(tz=timezone.utc).isoformat(),
    }

    if _latencies:
        _latencies.sort()
        n = len(_latencies)
        result["lat_p50_ms"]  = round(_latencies[n // 2], 1)
        result["lat_p95_ms"]  = round(_latencies[int(n * 0.95)], 1)
        result["lat_p99_ms"]  = round(_latencies[int(n * 0.99)], 1)
        result["lat_max_ms"]  = round(_latencies[-1], 1)
        result["lat_samples"] = n

    print(f"  done: produced={result['produced']:,} actual_rps={result['actual_rps']} "
          f"MB/s={result['actual_mbps']} max_lag={result['max_lag']} "
          f"final_lag={final_lag} under_rep={under_rep}")
    if _latencies:
        print(f"  latency p50={result.get('lat_p50_ms')}ms p95={result.get('lat_p95_ms')}ms "
              f"p99={result.get('lat_p99_ms')}ms ({result['lat_samples']} samples)")

    return result


def _sample_consumer_latency(result: dict, group: str,
                              n_samples: int, timeout_s: int):
    """Read recent msgs from Kafka to compute e2e latency distribution."""
    from confluent_kafka import Consumer
    try:
        c = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": group,
            "auto.offset.reset": "latest",
            "enable.auto.commit": False,
        })
        c.subscribe([KAFKA_TOPIC])
        latencies = []
        t0 = time.time()
        while len(latencies) < n_samples and time.time() - t0 < timeout_s:
            msg = c.poll(1.0)
            if msg is None or msg.error():
                continue
            try:
                d = json.loads(msg.value())
                if "emit_t" in d:
                    latencies.append((time.time() - d["emit_t"]) * 1000)
            except Exception:
                pass
        c.close()
        if latencies:
            latencies.sort()
            n = len(latencies)
            result["lat_p50_ms"]  = round(latencies[n // 2], 1)
            result["lat_p95_ms"]  = round(latencies[int(n * 0.95)], 1)
            result["lat_p99_ms"]  = round(latencies[int(n * 0.99)], 1)
            result["lat_max_ms"]  = round(latencies[-1], 1)
            result["lat_samples"] = n
    except Exception as e:
        result["lat_error"] = str(e)


# ── Save results ──────────────────────────────────────────────────────────────

def save_csv(run_id: str, records: list[dict]):
    if not records:
        return
    path = RESULTS_DIR / f"{run_id}.csv"
    fields = sorted({k for r in records for k in r})
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fields, extrasaction="ignore")
        w.writeheader()
        w.writerows(records)
    print(f"\n[saved] {path}")


# ── Sweep mode ────────────────────────────────────────────────────────────────

SWEEP_CONFIG = [
    # (slice, rate_rps, duration_s)
    ("small",   1_000,  60),
    ("small",   3_000,  60),
    ("small",  10_000,  60),
    ("medium",  3_000,  90),
    ("medium", 10_000,  90),
    ("large",   3_000, 120),
    ("large",  10_000, 120),
    ("large",  20_000, 120),
]


def run_sweep(run_id: str) -> list[dict]:
    records = []
    for i, (sl, rate, dur) in enumerate(SWEEP_CONFIG):
        start, end, vlim = SLICES[sl]
        sub_id = f"{run_id}_{sl}_{rate}"
        r = run_realistic(sub_id, start, end, vlim, rate, dur,
                          group=f"bm-sweep-{i}-{int(time.time())}",
                          slice_name=sl)
        records.append(r)
        time.sleep(5)  # let cluster settle
    return records


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="Kafka cluster benchmark")
    ap.add_argument("--mode", choices=["perf", "realistic", "sweep"],
                    default="realistic")
    ap.add_argument("--run-id", default=f"kf_{int(time.time())}")
    # perf mode
    ap.add_argument("--msgs",     type=int, default=500_000)
    ap.add_argument("--msg-size", type=int, default=256,
                    help="Payload bytes for perf mode")
    ap.add_argument("--acks",     default="1", choices=["0", "1", "all"])
    ap.add_argument("--compression", default="zstd",
                    choices=["none", "gzip", "snappy", "lz4", "zstd"])
    # realistic mode
    ap.add_argument("--slice",    choices=["small", "medium", "large"],
                    default="small")
    ap.add_argument("--rate",     type=int, default=3_000)
    ap.add_argument("--duration", type=int, default=120,
                    help="Produce duration (seconds). 0 = exhaust dataset.")
    ap.add_argument("--max-rows", type=int, default=0,
                    help="Cap rows fetched from Doris (0=no cap, useful for large slice).")
    args = ap.parse_args()

    records = []

    if args.mode == "perf":
        r = run_perf_baseline(args.run_id, args.msgs, args.msg_size,
                              args.rate, args.acks, args.compression)
        records.append(r)

    elif args.mode == "realistic":
        start, end, vlim = SLICES[args.slice]
        r = run_realistic(args.run_id, start, end, vlim, args.rate,
                          args.duration, group=f"bm-{args.run_id}",
                          max_rows=args.max_rows, slice_name=args.slice)
        records.append(r)

    elif args.mode == "sweep":
        records = run_sweep(args.run_id)

    save_csv(args.run_id, records)

    # Print summary table
    print("\n── Summary ──────────────────────────────────────────────")
    header = ["run_id", "mode", "target_rate", "actual_rps",
              "lat_p99_ms", "max_lag", "under_replicated"]
    print("  " + " | ".join(f"{h:>16}" for h in header))
    for r in records:
        row = [str(r.get(h, "-")) for h in header]
        print("  " + " | ".join(f"{v:>16}" for v in row))


if __name__ == "__main__":
    main()
