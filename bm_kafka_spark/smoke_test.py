"""
Smoke test: verify Kafka cluster + Spark pipeline end-to-end.

Steps:
  1. Produce N msgs from Doris small slice (5 vehicles, 2025-06-20)
  2. Consume and count via kafka-consumer-perf-test.sh
  3. Quick Spark read from Kafka to verify schema
  4. Print PASS/FAIL per step

Usage:
    uv run python bm_kafka_spark/smoke_test.py
    uv run python bm_kafka_spark/smoke_test.py --msgs 500 --rate 200
"""
import argparse
import json
import subprocess
import sys
import time
import threading
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))

from stackie.common import (
    KAFKA_BOOTSTRAP, KAFKA_TOPIC,
    DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS,
)

KAFKA_BIN = "/opt/kafka/bin"
BOOTSTRAP = KAFKA_BOOTSTRAP
TOPIC = KAFKA_TOPIC


# ── Step 1: produce from Doris via confluent-kafka ────────────────────────────

def produce_smoke(n_msgs: int, rate_rps: int) -> dict:
    import pymysql
    from confluent_kafka import Producer

    db = pymysql.connect(
        host=DORIS_FE, port=DORIS_MYSQL_PORT,
        user=DORIS_USER, password=DORIS_PASS,
        database="stackie",
        cursorclass=pymysql.cursors.DictCursor,
    )

    prod = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "compression.type": "zstd",
        "linger.ms": 5,
        "batch.size": 65536,
    })

    delivered = {"ok": 0, "err": 0}

    def cb(err, _msg):
        if err:
            delivered["err"] += 1
        else:
            delivered["ok"] += 1

    with db.cursor() as cur:
        cur.execute(
            "SELECT vehicle, datetime, x, y, speed "
            "FROM stackie.gps_raw "
            "WHERE event_date='2025-06-20' "
            "  AND vehicle IN ("
            "    SELECT DISTINCT vehicle FROM stackie.gps_raw "
            "    WHERE event_date='2025-06-20' LIMIT 5"
            "  ) "
            "ORDER BY datetime LIMIT %s",
            (n_msgs,),
        )
        rows = cur.fetchall()

    t0 = time.time()
    for i, row in enumerate(rows):
        msg = {
            "vehicle": row["vehicle"],
            "event_t": int(row["datetime"]) // 1000,  # epoch ms → s
            "emit_t":  time.time(),
            "x":       float(row["x"] or 0),
            "y":       float(row["y"] or 0),
            "speed":   float(row["speed"] or 0),
            "seq":     i,
        }
        prod.produce(TOPIC, value=json.dumps(msg).encode(),
                     key=row["vehicle"].encode(), callback=cb)
        if i % 200 == 0:
            prod.poll(0)
        if rate_rps > 0 and i % 100 == 0:
            target = t0 + i / rate_rps
            lag = target - time.time()
            if lag > 0:
                time.sleep(lag)

    prod.flush(timeout=10)
    elapsed = time.time() - t0
    return {
        "produced": delivered["ok"],
        "errors":   delivered["err"],
        "elapsed_s": round(elapsed, 2),
        "actual_rps": round(delivered["ok"] / max(elapsed, 0.01)),
    }


# ── Step 2: consume with timeout and count ────────────────────────────────────

def consume_smoke(n_expected: int, timeout_s: int = 30) -> dict:
    from confluent_kafka import Consumer, KafkaException

    group = f"smoke-test-{int(time.time())}"
    c = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    c.subscribe([TOPIC])

    count = 0
    t0 = time.time()
    last_msg_t = time.time()
    latencies = []

    while count < n_expected and (time.time() - last_msg_t) < timeout_s:
        msg = c.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            break
        count += 1
        last_msg_t = time.time()
        try:
            data = json.loads(msg.value())
            if "emit_t" in data:
                latencies.append((time.time() - data["emit_t"]) * 1000)
        except Exception:
            pass

    c.close()
    elapsed = time.time() - t0
    result = {"consumed": count, "elapsed_s": round(elapsed, 2)}
    if latencies:
        latencies.sort()
        result["lat_p50_ms"] = round(latencies[len(latencies)//2], 1)
        result["lat_p99_ms"] = round(latencies[int(len(latencies)*0.99)], 1)
        result["lat_max_ms"] = round(latencies[-1], 1)
    return result


# ── Step 3: Spark schema smoke ─────────────────────────────────────────────────

def spark_smoke(n_msgs: int) -> dict:
    try:
        import findspark; findspark.init()
        from pyspark.sql import SparkSession
        import pyspark.sql.functions as F

        spark = (
            SparkSession.builder
            .appName("smoke_test")
            .master("spark://stackie1:7077")
            .config("spark.pyspark.driver.python", sys.executable)
            .config("spark.pyspark.python", sys.executable)
            .config("spark.executor.memory", "512m")
            .config("spark.cores.max", "3")
            .getOrCreate()
        )
        spark.sparkContext.setLogLevel("WARN")

        t0 = time.time()
        df = (
            spark.read
            .format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        parsed = (
            df.select(F.col("value").cast("string"))
            .select(F.from_json("value", "vehicle STRING, event_t LONG, "
                                "x DOUBLE, y DOUBLE, speed DOUBLE, seq INT").alias("d"))
            .select("d.*")
            .filter(F.col("vehicle").isNotNull())
        )

        row_count = parsed.count()
        elapsed = time.time() - t0
        spark.stop()
        return {"spark_rows": row_count, "elapsed_s": round(elapsed, 2), "status": "PASS"}
    except Exception as e:
        return {"spark_rows": 0, "elapsed_s": 0, "status": "FAIL", "error": str(e)[:200]}


# ── Cluster health check ───────────────────────────────────────────────────────

def cluster_health() -> dict:
    result = {}
    try:
        out = subprocess.check_output(
            [f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
             "--describe", "--topic", TOPIC],
            stderr=subprocess.DEVNULL, timeout=10, text=True,
        )
        lines = [l for l in out.strip().split("\n") if l.startswith("\tTopic:")]
        n_parts = len(lines)
        under_rep = sum(1 for l in lines if "Isr:" in l and
                        len(l.split("Isr:")[1].split()[0].split(",")) <
                        len(l.split("Replicas:")[1].split()[0].split(",")))
        result["partitions"] = n_parts
        result["under_replicated"] = under_rep
        result["health"] = "PASS" if under_rep == 0 and n_parts == 12 else "WARN"
    except Exception as e:
        result["health"] = "FAIL"
        result["error"] = str(e)
    return result


# ── Main ──────────────────────────────────────────────────────────────────────

def main():
    ap = argparse.ArgumentParser(description="Kafka+Spark smoke test")
    ap.add_argument("--msgs", type=int, default=1000)
    ap.add_argument("--rate", type=int, default=500, help="produce rate rps")
    ap.add_argument("--no-spark", action="store_true")
    args = ap.parse_args()

    print("=" * 60)
    print("SMOKE TEST")
    print("=" * 60)

    print("\n[1] Cluster health check...")
    health = cluster_health()
    print(f"    partitions={health.get('partitions')} under_replicated={health.get('under_replicated')} → {health['health']}")
    if health["health"] == "FAIL":
        print("    ABORT: cluster not healthy")
        sys.exit(1)

    print(f"\n[2] Producing {args.msgs} msgs from Doris small slice (rate={args.rate} rps)...")
    prod_result = produce_smoke(args.msgs, args.rate)
    print(f"    produced={prod_result['produced']} errors={prod_result['errors']} "
          f"elapsed={prod_result['elapsed_s']}s rps={prod_result['actual_rps']}")
    if prod_result["errors"] > 0 or prod_result["produced"] < args.msgs * 0.99:
        print("    WARN: some messages lost during produce")

    print(f"\n[3] Consuming (expect {prod_result['produced']} msgs)...")
    cons_result = consume_smoke(prod_result["produced"])
    print(f"    consumed={cons_result['consumed']} elapsed={cons_result['elapsed_s']}s")
    if "lat_p50_ms" in cons_result:
        print(f"    latency p50={cons_result['lat_p50_ms']}ms "
              f"p99={cons_result['lat_p99_ms']}ms max={cons_result['lat_max_ms']}ms")
    cons_ok = cons_result["consumed"] >= prod_result["produced"] * 0.99
    print(f"    → {'PASS' if cons_ok else 'FAIL'}")

    if not args.no_spark:
        print(f"\n[4] Spark batch read from Kafka...")
        spark_result = spark_smoke(prod_result["produced"])
        print(f"    rows={spark_result['spark_rows']} elapsed={spark_result['elapsed_s']}s "
              f"→ {spark_result['status']}")
        if spark_result.get("error"):
            print(f"    error: {spark_result['error']}")
    else:
        spark_result = {"status": "SKIP"}

    print("\n" + "=" * 60)
    all_pass = (
        health["health"] in ("PASS", "WARN") and
        cons_ok and
        (args.no_spark or spark_result["status"] == "PASS")
    )
    print(f"SMOKE TEST: {'PASS ✓' if all_pass else 'FAIL ✗'}")
    print("=" * 60)
    sys.exit(0 if all_pass else 1)


if __name__ == "__main__":
    main()
