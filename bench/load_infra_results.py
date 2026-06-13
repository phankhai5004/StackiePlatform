"""Load Kafka and Spark infra benchmark CSV results into ufms.infra_bench_results."""
import csv, glob, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import stream_load

RESULTS = Path(__file__).parent.parent / "results"

rows = []

# ── Kafka results ────────────────────────────────────────────────────────────
for f in sorted(glob.glob(str(RESULTS / "kafka" / "K*.csv"))):
    run_id = Path(f).stem
    test_id = run_id.split("_")[0] + "-" + run_id.split("_")[1]  # e.g. K2-rate
    with open(f) as fp:
        r = list(csv.DictReader(fp))
    if not r:
        continue
    d = r[0]  # one row per run
    rows.append({
        "run_id":          run_id,
        "layer":           "kafka",
        "test_id":         test_id,
        "rate_target_rps": int(d.get("target_rate", 0) or 0),
        "rate_actual_rps": float(d.get("actual_rps", 0) or 0),
        "msg_count":       int(d.get("n_msgs", 0) or 0),
        "acks":            str(d.get("acks", "1")),
        "payload_b":       int(d.get("msg_size", 300) or 300),
        "p50_ms":          float(d.get("lat_p50_ms", 0) or 0),
        "p95_ms":          float(d.get("lat_p95_ms", 0) or 0),
        "p99_ms":          float(d.get("lat_p99_ms", 0) or 0),
        "p999_ms":         float(d.get("lat_p999_ms", 0) or 0),
        "throughput_rps":  float(d.get("actual_rps", 0) or 0),
        "notes":           f"mode={d.get('mode','')} comp=zstd size={d.get('msg_size','')}B",
    })

# ── Spark results ─────────────────────────────────────────────────────────────
for d in sorted(glob.glob(str(RESULTS / "spark" / "SS*"))):
    run_id = Path(d).name
    sf = Path(d) / "summary.csv"
    if not sf.exists():
        continue
    with open(sf) as fp:
        rows_s = list(csv.DictReader(fp))
    if not rows_s:
        continue
    s = rows_s[0]
    # Determine test_id from run_id prefix
    parts = run_id.split("_")
    test_id = parts[0] + "-" + parts[1]  # SS1-nosink, SS2-sink, SS3-trigger, SS4-cores, SS5-shuf
    sink_mode = "no-sink" if "nosink" in run_id else "doris"
    rows.append({
        "run_id":           run_id,
        "layer":            "spark",
        "test_id":          test_id,
        "rate_target_rps":  int(s.get("rate", 0) or 0),
        "rate_actual_rps":  float(s.get("avg_input_rps", 0) or 0),
        "throughput_rps":   float(s.get("avg_processed_rps", 0) or 0),
        "trigger_s":        float(s.get("trigger_s", 10) or 10),
        "parallelism":      int(s.get("max_cores", 21) or 21),
        "p50_ms":           float(s.get("spark_lat_p50_ms", 0) or 0),
        "p99_ms":           float(s.get("spark_lat_p99_ms", 0) or 0),
        "consumer_lag_max": int(s.get("max_lag", 0) or 0),
        "dropped_count":    int(s.get("dropped_rows_total", 0) or 0),
        "notes":            f"sink={sink_mode} trigger={s.get('trigger_s',10)}s cores={s.get('max_cores',21)}",
    })

print(f"Loading {len(rows)} rows to infra_bench_results...")
ok = stream_load("infra_bench_results", rows)
print("OK" if ok else "FAILED")

# Verify
import pymysql
conn = pymysql.connect(host="stackie1", port=9030, user="root",
                       password="Stackie@DATN253", database="ufms",
                       cursorclass=pymysql.cursors.DictCursor)
with conn.cursor() as c:
    c.execute("SELECT layer, test_id, COUNT(*) n FROM infra_bench_results GROUP BY layer, test_id ORDER BY layer, test_id")
    for r in c.fetchall():
        print(f"  {r['layer']:8} {r['test_id']:16} n={r['n']}")
conn.close()
