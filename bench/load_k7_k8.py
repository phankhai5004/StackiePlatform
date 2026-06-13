"""Load K7 (partitions) + K8 (broker-kill) results into ufms.infra_bench_results."""
import csv
import glob
import re
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from stackie.common import stream_load

ROOT = Path(__file__).resolve().parent.parent


def parse_perf(p: Path) -> dict:
    with open(p) as f:
        last = ""
        for line in f:
            if "records sent" in line and "th." in line:
                last = line.strip()
    if not last:
        return {}
    m = re.search(
        r"(\d+) records sent.*?(\d+\.?\d*) records/sec \((\d+\.?\d*) MB/sec\), "
        r"(\d+\.?\d*) ms avg latency, (\d+\.?\d*) ms max latency, "
        r"(\d+) ms 50th, (\d+) ms 95th, (\d+) ms 99th, (\d+) ms 99\.9th",
        last,
    )
    if not m:
        return {}
    return {
        "msg_count": int(m.group(1)),
        "rps":       float(m.group(2)),
        "p50":       int(m.group(6)),
        "p95":       int(m.group(7)),
        "p99":       int(m.group(8)),
        "p999":      int(m.group(9)),
    }


rows = []

# K7 — one row per perf-test file
for f in sorted(glob.glob(str(ROOT / "results" / "kafka" / "k7_p*.txt"))):
    fname = Path(f).stem
    m = re.match(r"k7_p(\d+)_r(\d+)_(\d+)", fname)
    if not m:
        continue
    parts, rep, ts = int(m.group(1)), int(m.group(2)), int(m.group(3))
    d = parse_perf(Path(f))
    if not d:
        continue
    rows.append({
        "run_id":          fname,
        "layer":           "kafka",
        "test_id":         "K7-parts",
        "ts_start":        ts,
        "ts_end":          ts + int(d["msg_count"] / max(d["rps"], 1)),
        "duration_s":      int(d["msg_count"] / max(d["rps"], 1)),
        "rate_actual_rps": d["rps"],
        "msg_count":       d["msg_count"],
        "partitions":      parts,
        "replication":     3,
        "acks":            "1",
        "compression":     "zstd",
        "payload_b":       300,
        "p50_ms":          d["p50"],
        "p95_ms":          d["p95"],
        "p99_ms":          d["p99"],
        "p999_ms":         d["p999"],
        "notes":           "K7 partition count sweep",
    })

# K8 — one row from timeseries summary
for f in sorted(glob.glob(str(ROOT / "results" / "kafka" /
                              "k8_brokerkill_*_timeseries.csv"))):
    fname = Path(f).stem.replace("_timeseries", "")
    ts_match = re.match(r"k8_brokerkill_(\d+)", fname)
    if not ts_match:
        continue
    ts = int(ts_match.group(1))
    events = {}
    peak_lag = 0
    peak_ur = 0
    with open(f) as fp:
        for r in csv.DictReader(fp):
            events.setdefault(r["event"], int(r["t_s"]))
            peak_lag = max(peak_lag, int(r["lag_total"]))
            peak_ur = max(peak_ur, int(r["under_replicated"]))
    kill_t = events.get("kill_done")
    restore_t = events.get("restore_done")
    recovered_t = events.get("recovered")
    rows.append({
        "run_id":            fname,
        "layer":             "kafka",
        "test_id":           "K8-brokerkill",
        "ts_start":          ts,
        "ts_end":            ts + max(events.values()) if events else ts,
        "duration_s":        max(events.values()) if events else 0,
        "rate_target_rps":   10000,
        "msg_count":         2400000,
        "partitions":        12,
        "replication":       3,
        "acks":              "all",
        "consumer_lag_max":  peak_lag,
        "recovery_s":        (recovered_t - kill_t) if (recovered_t and kill_t) else None,
        "error_count":       peak_ur,
        "notes":             f"K8 broker-kill stackie2; kill_t={kill_t}s restore_t={restore_t}s "
                             f"recovered={'yes' if recovered_t else 'no (240s budget exceeded)'}",
    })

print(f"Loading {len(rows)} K7+K8 rows into ufms.infra_bench_results")
# strip None
rows = [{k: v for k, v in r.items() if v is not None} for r in rows]
ok = stream_load("infra_bench_results", rows)
print("Stream Load ok:", ok)
