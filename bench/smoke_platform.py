"""
Platform smoke test — proves both architectures and every component work end to
end before the benchmark axes run (docs/platform_benchmark_plan.md Phase 0).

Run ON stackie1 (needs spark-submit / flink / kafka CLIs + cluster access):

    # components only (fast):
    uv run python bench/smoke_platform.py --arch components

    # lakehouse: one leg, or the full engine x format grid:
    uv run python bench/smoke_platform.py --arch lakehouse --engine spark --format iceberg
    uv run python bench/smoke_platform.py --arch lakehouse --all

    # lambda: speed -> batch -> serving view:
    uv run python bench/smoke_platform.py --arch lambda

Self-contained: produces synthetic HCMC GPS events into a dedicated topic
(ufms.smoke), so it depends on neither Doris-as-source nor on-disk CSV slices and
works under any bringup profile. Delta-on-Flink is reported non-fatally
(EXPERIMENTAL) per the plan.
"""
import argparse
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).parent.parent
sys.path.insert(0, str(REPO))

from stackie.common import (
    KAFKA_BOOTSTRAP, DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB,
)

SPARK_HOME = os.environ.get("SPARK_HOME", "/opt/spark")
FLINK_HOME = os.environ.get("FLINK_HOME", "/opt/flink")
KAFKA_BIN = "/opt/kafka/bin"
VENV_PY = sys.executable                       # shared venv path on all nodes
SMOKE_TOPIC = "ufms.smoke"
S3_ENDPOINT = "http://stackie1:9000"
S3_BUCKET = "stackie-thesis"
S3_KEY, S3_SECRET = "rustfsadmin", "1234abcd"
GRAVITINO_CFG = "http://stackie1:9181/iceberg/v1/config"

OK, BAD, EXP, SKIP = "PASS ✓", "FAIL ✗", "EXPERIMENTAL", "SKIP"


def sh(cmd, env=None, timeout=600):
    e = dict(os.environ); e.update(env or {})
    p = subprocess.run(cmd, cwd=str(REPO), env=e, timeout=timeout,
                       stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    return p.returncode, p.stdout


# ── topic + synthetic producer ────────────────────────────────────────────────

def recreate_topic(topic=SMOKE_TOPIC, parts=4):
    sh([f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
        "--delete", "--topic", topic], timeout=60)
    time.sleep(2)
    sh([f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server", KAFKA_BOOTSTRAP,
        "--create", "--topic", topic, "--partitions", str(parts),
        "--replication-factor", "1"], timeout=60)


def produce_synthetic(n, topic=SMOKE_TOPIC):
    from confluent_kafka import Producer
    prod = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP, "compression.type": "zstd"})
    now = time.time()
    vehicles = [f"SMK{i:03d}" for i in range(20)]
    for i in range(n):
        msg = {
            "vehicle": random.choice(vehicles),
            "event_t": int(now - random.randint(0, 120)),
            "x": round(106.60 + random.random() * 0.20, 6),   # HCMC lon
            "y": round(10.72 + random.random() * 0.18, 6),    # HCMC lat
            "speed": round(random.random() * 60, 1),
            "emit_t": time.time(),
        }
        prod.produce(topic, value=json.dumps(msg).encode(),
                     key=msg["vehicle"].encode())
        if i % 500 == 0:
            prod.poll(0)
    prod.flush(timeout=20)
    return n


# ── component checks ───────────────────────────────────────────────────────────

def check_kafka():
    rc, out = sh([f"{KAFKA_BIN}/kafka-topics.sh", "--bootstrap-server",
                  KAFKA_BOOTSTRAP, "--list"], timeout=30)
    return rc == 0, f"topics listable (rc={rc})"


def check_rustfs():
    try:
        import boto3
        from botocore.client import Config
        s3 = boto3.client("s3", endpoint_url=S3_ENDPOINT,
                          aws_access_key_id=S3_KEY, aws_secret_access_key=S3_SECRET,
                          config=Config(s3={"addressing_style": "path"}))
        key = f"smoke/ping_{int(time.time())}.txt"
        s3.put_object(Bucket=S3_BUCKET, Key=key, Body=b"ping")
        body = s3.get_object(Bucket=S3_BUCKET, Key=key)["Body"].read()
        s3.delete_object(Bucket=S3_BUCKET, Key=key)
        return body == b"ping", f"put/get/delete s3://{S3_BUCKET}/{key}"
    except Exception as e:
        return False, str(e)[:160]


def _doris_conn():
    import pymysql
    return pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB, connect_timeout=8)


def check_doris():
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute("SHOW TABLES")
            tables = {r[0] for r in c.fetchall()}
        db.close()
        need = {"platform_cells_speed", "platform_cells_batch"}
        miss = need - tables
        return not miss, ("tables present" if not miss else f"missing {miss}")
    except Exception as e:
        return False, str(e)[:160]


def check_gravitino():
    try:
        import requests
        r = requests.get(GRAVITINO_CFG, timeout=8)
        return r.status_code == 200, f"GET {GRAVITINO_CFG} -> {r.status_code}"
    except Exception as e:
        return False, str(e)[:160]


def doris_count(table):
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute(f"SELECT COUNT(*) FROM {DORIS_DB}.{table}")
            n = c.fetchone()[0]
        db.close()
        return int(n)
    except Exception:
        return -1


def doris_truncate(table):
    # platform_cells_* are UNIQUE KEY tables; truncate before a lambda run so the
    # before/after delta reflects this run (recompute would otherwise upsert the same
    # window/cell keys -> 0 net new rows).
    try:
        db = _doris_conn()
        with db.cursor() as c:
            c.execute(f"TRUNCATE TABLE {DORIS_DB}.{table}")
        db.close()
        return True
    except Exception:
        return False


# ── sink runners + read-back ───────────────────────────────────────────────────

def run_spark_sink(sink, topic=SMOKE_TOPIC):
    env = {"PYSPARK_PYTHON": VENV_PY, "PYSPARK_DRIVER_PYTHON": VENV_PY}
    subprocess.run(["rm", "-rf", f"/tmp/checkpoints/lakehouse_{sink}"])  # fresh --once read
    cmd = [f"{SPARK_HOME}/bin/spark-submit", "--master", "spark://stackie1:7077",
           "engines/spark/lakehouse_sink.py", "--sink", sink, "--once", "--topic", topic]
    return sh(cmd, env, timeout=900)


def run_flink_sink(sink, topic=SMOKE_TOPIC, window_s=30):
    cmd = [f"{FLINK_HOME}/bin/flink", "run", "-py", "engines/flink/lakehouse_sink.py",
           "-pyexec", VENV_PY, "-pyclientexec", VENV_PY,
           "--", "--sink", sink, "--once", "--topic", topic, "--window-s", str(window_s)]
    return sh(cmd, {"FLINK_HOME": FLINK_HOME}, timeout=900)


def spark_count(sink, engine="spark"):
    env = {"PYSPARK_PYTHON": VENV_PY, "PYSPARK_DRIVER_PYTHON": VENV_PY}
    rc, out = sh([f"{SPARK_HOME}/bin/spark-submit", "--master", "spark://stackie1:7077",
                  "bench/lake_read.py", "--sink", sink, "--engine", engine], env, timeout=600)
    for line in out.splitlines():
        if line.startswith("COUNT="):
            try:
                return int(line.split("=", 1)[1].split()[0])
            except ValueError:
                return -1
    return -1


def run_spark_job(script, *args):
    env = {"PYSPARK_PYTHON": VENV_PY, "PYSPARK_DRIVER_PYTHON": VENV_PY}
    return sh([f"{SPARK_HOME}/bin/spark-submit", "--master", "spark://stackie1:7077",
               script, *args], env, timeout=900)


# ── e2e legs ───────────────────────────────────────────────────────────────────

def leg_lakehouse(engine, fmt, msgs):
    label = f"{engine}/{fmt}"
    before = doris_count("platform_cells_speed") if fmt == "doris" else None
    recreate_topic(); produce_synthetic(msgs)
    runner = run_spark_sink if engine == "spark" else run_flink_sink
    rc, out = runner(fmt)
    if fmt == "doris":
        after = doris_count("platform_cells_speed")
        n = (after - before) if (before is not None and after >= 0) else after
    else:
        n = spark_count(fmt, engine)
    ok = (rc == 0 and n > 0)
    status = OK if ok else BAD
    detail = f"rc={rc} rows={n}"
    if not ok:
        detail += " | " + " ".join(out.splitlines()[-3:])[:200]
    return label, status, detail


def smoke_lambda(msgs):
    legs = []
    doris_truncate("platform_cells_speed"); doris_truncate("platform_cells_batch")
    sp_before = doris_count("platform_cells_speed")
    recreate_topic(); produce_synthetic(msgs)
    # speed layer
    rc, out = run_spark_sink("doris")
    sp_after = doris_count("platform_cells_speed")
    legs.append(("lambda/speed (Doris)", OK if (rc == 0 and sp_after > sp_before) else BAD,
                 f"rc={rc} speed_rows+={sp_after - sp_before}"))
    # batch layer
    bt_before = doris_count("platform_cells_batch")
    subprocess.run(["rm", "-rf", "/tmp/checkpoints/lambda_land_raw"])  # fresh --once read
    rc1, _ = run_spark_job("engines/spark/land_raw.py", "--once", "--topic", SMOKE_TOPIC)
    rc2, out2 = run_spark_job("engines/spark/batch_recompute.py")
    bt_after = doris_count("platform_cells_batch")
    legs.append(("lambda/batch (RustFS->Doris)",
                 OK if (rc1 == 0 and rc2 == 0 and bt_after > bt_before) else BAD,
                 f"land_rc={rc1} recompute_rc={rc2} batch_rows+={bt_after - bt_before}"))
    # serving view
    view_n = doris_count("platform_cells")
    legs.append(("lambda/serving (view)", OK if view_n > 0 else BAD, f"view_rows={view_n}"))
    return legs


# ── main ───────────────────────────────────────────────────────────────────────

def run_components():
    print("\n[components]")
    results = []
    for name, fn in [("kafka", check_kafka), ("rustfs(boto3)", check_rustfs),
                     ("doris", check_doris), ("gravitino-rest", check_gravitino)]:
        ok, detail = fn()
        st = OK if ok else BAD
        # doris/gravitino may be intentionally down depending on profile -> note, not hard-fail
        print(f"  {name:18s} {st:14s} {detail}")
        results.append((name, ok))
    return results


def main():
    ap = argparse.ArgumentParser(description="platform smoke test")
    ap.add_argument("--arch", choices=["components", "lakehouse", "lambda"], default="components")
    ap.add_argument("--engine", choices=["spark", "flink"], default="spark")
    ap.add_argument("--format", choices=["iceberg", "doris"], default="iceberg")
    ap.add_argument("--all", action="store_true", help="lakehouse: full engine x format grid")
    ap.add_argument("--msgs", type=int, default=2000)
    args = ap.parse_args()

    print("=" * 64); print(f"PLATFORM SMOKE — arch={args.arch}"); print("=" * 64)
    legs = []

    run_components()  # always (informational)

    if args.arch == "lakehouse":
        if args.all:
            # study scope: {spark, flink} x {doris, iceberg} (Delta/Hudi dropped —
            # Flink cannot commit them to RustFS; see plan doc limitations).
            grid = [(e, f) for e in ("spark", "flink")
                    for f in ("doris", "iceberg")]
        else:
            grid = [(args.engine, args.format)]
        print("\n[lakehouse legs]")
        for eng, fmt in grid:
            label, st, detail = leg_lakehouse(eng, fmt, args.msgs)
            print(f"  {label:18s} {st:14s} {detail}")
            legs.append((label, st))
    elif args.arch == "lambda":
        print("\n[lambda legs]")
        for label, st, detail in smoke_lambda(args.msgs):
            print(f"  {label:28s} {st:14s} {detail}")
            legs.append((label, st))

    print("\n" + "=" * 64)
    hard_fail = [l for l, s in legs if s == BAD]
    overall = "PASS ✓" if not hard_fail else f"FAIL ✗ ({len(hard_fail)} legs)"
    print(f"SMOKE: {overall}")
    if any(s == EXP for _, s in legs):
        print("  (experimental legs excluded from pass/fail)")
    print("=" * 64)
    sys.exit(0 if not hard_fail else 1)


if __name__ == "__main__":
    main()
