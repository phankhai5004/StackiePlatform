"""K7 partition-count sweep + K8 broker-kill viz."""
import csv
import glob
import re
import sys
import collections
from pathlib import Path
from statistics import mean, stdev

import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "thesis_report" / "graphics" / "Evaluation"
FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
    "legend.fontsize": 9, "pdf.fonttype": 42,
    "savefig.dpi": 150, "savefig.bbox": "tight",
})


def parse_perf_test(path: Path) -> dict:
    """Parse kafka-producer-perf-test.sh stdout. Last line is summary."""
    with open(path) as f:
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
        "records":  int(m.group(1)),
        "rps":      float(m.group(2)),
        "mbps":     float(m.group(3)),
        "avg_ms":   float(m.group(4)),
        "max_ms":   float(m.group(5)),
        "p50_ms":   int(m.group(6)),
        "p95_ms":   int(m.group(7)),
        "p99_ms":   int(m.group(8)),
        "p999_ms":  int(m.group(9)),
    }


# ── K7 — partition sweep ─────────────────────────────────────────────────────

def k7():
    buckets = collections.defaultdict(list)
    for f in sorted(glob.glob(str(ROOT / "results" / "kafka" / "k7_p*.txt"))):
        fname = Path(f).stem
        m = re.match(r"k7_p(\d+)_r\d+_\d+", fname)
        if not m:
            continue
        parts = int(m.group(1))
        d = parse_perf_test(f)
        if d:
            buckets[parts].append(d)

    if not buckets:
        print("K7: no results found")
        return

    parts_sorted = sorted(buckets.keys())
    print(f"K7 buckets: {parts_sorted}")
    for p in parts_sorted:
        rs = buckets[p]
        print(f"  p={p}: n={len(rs)} rps={mean(r['rps'] for r in rs):.0f} "
              f"p99={mean(r['p99_ms'] for r in rs):.0f}ms")

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.5))
    rps_mean = [mean(r["rps"] for r in buckets[p])      for p in parts_sorted]
    rps_std  = [stdev(r["rps"] for r in buckets[p]) if len(buckets[p])>1 else 0
                                                             for p in parts_sorted]
    p99_mean = [mean(r["p99_ms"] for r in buckets[p])   for p in parts_sorted]
    p99_std  = [stdev(r["p99_ms"] for r in buckets[p]) if len(buckets[p])>1 else 0
                                                             for p in parts_sorted]

    axes[0].errorbar(parts_sorted, rps_mean, yerr=rps_std,
                     marker="o", lw=2, capsize=4, color="#E25822")
    axes[0].set_xlabel("Number of partitions")
    axes[0].set_ylabel("Sustained throughput (records/s)")
    axes[0].set_title("(a) K7 — Throughput vs partition count")
    axes[0].axhline(30000, color="green", linestyle="--", lw=1.5,
                    label="30K rps target")
    axes[0].grid(alpha=0.3)
    axes[0].legend(loc="lower left")
    for x, y in zip(parts_sorted, rps_mean):
        axes[0].annotate(f"{y/1000:.1f}k", (x, y),
                         textcoords="offset points", xytext=(0, 8),
                         ha="center", fontsize=8)

    axes[1].errorbar(parts_sorted, p99_mean, yerr=p99_std,
                     marker="s", lw=2, capsize=4, color="#1f77b4")
    axes[1].set_xlabel("Number of partitions")
    axes[1].set_ylabel("Producer p99 latency (ms)")
    axes[1].set_title("(b) K7 — Latency vs partition count")
    axes[1].grid(alpha=0.3)
    for x, y in zip(parts_sorted, p99_mean):
        axes[1].annotate(f"{y:.0f}", (x, y),
                         textcoords="offset points", xytext=(0, 8),
                         ha="center", fontsize=8)
    plt.tight_layout()
    plt.savefig(FIG / "eval_kafka_partitions.pdf")
    plt.savefig(FIG / "eval_kafka_partitions.png", dpi=110)
    plt.close()
    print("Saved eval_kafka_partitions.pdf")

    # csv summary
    out_csv = ROOT / "results" / "thesis_tables" / "k7_partitions.csv"
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="") as fp:
        w = csv.writer(fp)
        w.writerow(["partitions", "n", "rps_mean", "rps_std",
                    "p50_ms", "p95_ms", "p99_ms", "p999_ms"])
        for p in parts_sorted:
            rs = buckets[p]
            w.writerow([p, len(rs),
                        round(mean(r["rps"] for r in rs), 1),
                        round(stdev(r["rps"] for r in rs) if len(rs)>1 else 0, 1),
                        round(mean(r["p50_ms"] for r in rs)),
                        round(mean(r["p95_ms"] for r in rs)),
                        round(mean(r["p99_ms"] for r in rs)),
                        round(mean(r["p999_ms"] for r in rs))])
    print(f"Saved {out_csv}")


# ── K8 — broker kill timeseries ──────────────────────────────────────────────

def k8():
    files = sorted(glob.glob(str(ROOT / "results" / "kafka" /
                                  "k8_brokerkill_*_timeseries.csv")))
    if not files:
        print("K8: no timeseries found")
        return
    ts_file = files[-1]  # latest
    print(f"K8 reading {ts_file}")

    rows = []
    with open(ts_file) as f:
        for r in csv.DictReader(f):
            rows.append(r)
    if not rows:
        return

    t = [int(r["t_s"]) for r in rows]
    lag = [int(r["lag_total"]) for r in rows]
    ur = [int(r["under_replicated"]) for r in rows]
    events = {r["event"]: int(r["t_s"]) for r in rows}

    kill_t    = events.get("kill_done")
    restore_t = events.get("restore_done")
    recover_t = events.get("recovered")

    fig, axes = plt.subplots(2, 1, figsize=(9, 5), sharex=True)
    axes[0].plot(t, lag, lw=2, color="#E25822", label="Consumer lag")
    axes[0].fill_between(t, 0, lag, alpha=0.2, color="#E25822")
    axes[0].set_ylabel("Consumer lag (messages)")
    axes[0].set_title("K8 / R1 — Broker kill recovery on stackie2")
    axes[0].grid(alpha=0.3)

    if kill_t is not None:
        axes[0].axvline(kill_t, color="red", linestyle="--", lw=1.5,
                        label=f"broker killed @ t={kill_t}s")
    if restore_t is not None:
        axes[0].axvline(restore_t, color="green", linestyle="--", lw=1.5,
                        label=f"broker restored @ t={restore_t}s")
    if recover_t is not None:
        axes[0].axvline(recover_t, color="blue", linestyle=":", lw=1.5,
                        label=f"lag $\\leq$100 @ t={recover_t}s")
    axes[0].legend(loc="upper left", fontsize=8)

    axes[1].plot(t, ur, lw=2, color="#9C27B0", marker="x", markersize=4)
    axes[1].set_xlabel("Time since start (s)")
    axes[1].set_ylabel("Under-replicated partitions")
    axes[1].grid(alpha=0.3)
    if kill_t is not None:
        axes[1].axvline(kill_t, color="red", linestyle="--", lw=1.0)
    if restore_t is not None:
        axes[1].axvline(restore_t, color="green", linestyle="--", lw=1.0)

    plt.tight_layout()
    plt.savefig(FIG / "eval_kafka_broker_kill.pdf")
    plt.savefig(FIG / "eval_kafka_broker_kill.png", dpi=110)
    plt.close()
    print("Saved eval_kafka_broker_kill.pdf")

    # summary
    peak_lag = max(lag) if lag else 0
    if kill_t is not None and recover_t is not None:
        recovery_s = recover_t - kill_t
    else:
        recovery_s = None
    print(f"K8 summary: kill_t={kill_t}s restore_t={restore_t}s "
          f"recover_t={recover_t}s peak_lag={peak_lag} recovery={recovery_s}s")


if __name__ == "__main__":
    if len(sys.argv) > 1 and sys.argv[1] == "k7":
        k7()
    elif len(sys.argv) > 1 and sys.argv[1] == "k8":
        k8()
    else:
        k7()
        k8()
