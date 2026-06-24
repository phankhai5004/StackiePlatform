#!/usr/bin/env python3
"""Transport-latency probe: per-message producer->consumer latency through Kafka.

Reads JSON telemetry messages (each carries ``emit_t`` = the producer's wall-clock
send time) and computes latency = recv_wall_clock - emit_t for every message over
a measurement window, then prints percentiles. This is the *transport* latency of
the Kafka path (produce -> broker -> fetch), independent of any windowed
aggregation in the engines, so it is sensitive to link delay/loss the way the
windowed top-K emission latency is not.

Run on the SAME node as the producer (stackie1) so emit_t and the receive clock
share a wall clock (no NTP-offset confound). Used by bench/run_net_latency.sh.

Output (one CSV line): <label>,<count>,<p50_ms>,<p95_ms>,<p99_ms>
"""
import argparse
import json
import sys
import time

from confluent_kafka import Consumer


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--topic", required=True)
    ap.add_argument("--seconds", type=int, default=30)
    ap.add_argument("--bootstrap",
                    default="stackie1:9092,stackie2:9092,stackie3:9092")
    ap.add_argument("--label", default="")
    a = ap.parse_args()

    c = Consumer({
        "bootstrap.servers": a.bootstrap,
        "group.id": f"netprobe_{int(time.time()*1000)}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })
    c.subscribe([a.topic])

    lat = []
    deadline = time.time() + a.seconds
    while time.time() < deadline:
        msg = c.poll(0.5)
        if msg is None or msg.error():
            continue
        try:
            emit = float(json.loads(msg.value()).get("emit_t", 0))
        except Exception:
            continue
        if emit <= 0:
            continue
        lat_ms = (time.time() - emit) * 1000.0
        if 0 <= lat_ms < 600000:          # drop clock-skew / stale outliers
            lat.append(lat_ms)
    c.close()

    if not lat:
        print(f"{a.label},0,NA,NA,NA")
        return
    lat.sort()
    def pct(p):
        return lat[min(len(lat) - 1, int(p / 100.0 * len(lat)))]
    print(f"{a.label},{len(lat)},{pct(50):.1f},{pct(95):.1f},{pct(99):.1f}")


if __name__ == "__main__":
    main()
