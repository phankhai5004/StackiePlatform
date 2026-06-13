"""Doris D-sweep visualization."""
import csv
import glob
import collections
from pathlib import Path
from statistics import mean, stdev

import matplotlib.pyplot as plt
import numpy as np

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "Evaluation"
FIG_DIR.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
    "legend.fontsize": 9, "pdf.fonttype": 42,
    "savefig.dpi": 150, "savefig.bbox": "tight",
})

rows = []
for f in sorted(glob.glob(str(ROOT / "results" / "doris" / "d*.csv"))):
    with open(f) as fp:
        r = list(csv.DictReader(fp))
        if r:
            rows.append(r[0])

d1 = collections.defaultdict(list)
d2 = collections.defaultdict(list)
for r in rows:
    if r["test_id"] == "D1-batch":
        d1[int(r["batch_rows"])].append(r)
    elif r["test_id"] == "D2-conc":
        d2[int(r["concurrency"])].append(r)


def stats(rs, key):
    vs = [float(r[key]) for r in rs]
    return mean(vs), (stdev(vs) if len(vs) > 1 else 0)


# ── D1 batch sweep ────────────────────────────────────────────────────────────
batches = sorted([b for b in d1 if len(d1[b]) >= 3])
tp_mean = [stats(d1[b], "throughput_rps")[0] for b in batches]
tp_std  = [stats(d1[b], "throughput_rps")[1] for b in batches]
lat_p99 = [stats(d1[b], "load_p99_ms")[0]    for b in batches]
lat_p99s = [stats(d1[b], "load_p99_ms")[1]   for b in batches]

fig, axes = plt.subplots(1, 2, figsize=(9, 3.5))
axes[0].errorbar(batches, tp_mean, yerr=tp_std, marker="o", lw=2,
                 capsize=4, color="#E25822")
axes[0].set_xscale("log")
axes[0].set_xlabel("Rows per Stream Load batch")
axes[0].set_ylabel("Throughput (rows / second)")
axes[0].set_title("(a) D1 — Sink throughput vs batch size")
axes[0].axhline(15000, color="green", linestyle="--", lw=1.5,
                label="15K rows/s baseline target")
axes[0].grid(alpha=0.3)
axes[0].legend(loc="lower right")
for x, y in zip(batches, tp_mean):
    axes[0].annotate(f"{y/1000:.1f}k", (x, y),
                     textcoords="offset points", xytext=(0, 8),
                     ha="center", fontsize=8)

axes[1].errorbar(batches, lat_p99, yerr=lat_p99s, marker="s", lw=2,
                 capsize=4, color="#1f77b4")
axes[1].set_xscale("log")
axes[1].set_xlabel("Rows per Stream Load batch")
axes[1].set_ylabel("Per-load p99 latency (ms)")
axes[1].set_title("(b) D1 — Per-load latency vs batch size")
axes[1].grid(alpha=0.3)
for x, y in zip(batches, lat_p99):
    axes[1].annotate(f"{y:.0f}", (x, y),
                     textcoords="offset points", xytext=(0, 8),
                     ha="center", fontsize=8)
plt.tight_layout()
plt.savefig(FIG_DIR / "eval_doris_batch.pdf")
plt.savefig(FIG_DIR / "eval_doris_batch.png", dpi=110)
plt.close()
print("Saved eval_doris_batch.pdf")


# ── D2 concurrency sweep ──────────────────────────────────────────────────────
concs = sorted([c for c in d2 if len(d2[c]) >= 3])
tp_mean = [stats(d2[c], "throughput_rps")[0] for c in concs]
tp_std  = [stats(d2[c], "throughput_rps")[1] for c in concs]
lat_p99 = [stats(d2[c], "load_p99_ms")[0]    for c in concs]
lat_p99s = [stats(d2[c], "load_p99_ms")[1]   for c in concs]

fig, axes = plt.subplots(1, 2, figsize=(9, 3.5))
axes[0].errorbar(concs, tp_mean, yerr=tp_std, marker="o", lw=2,
                 capsize=4, color="#4CAF50")
axes[0].set_xlabel("Concurrent loader threads")
axes[0].set_ylabel("Aggregate throughput (rows / second)")
axes[0].set_title("(a) D2 — Throughput vs concurrency (batch=5K)")
axes[0].grid(alpha=0.3)
for x, y in zip(concs, tp_mean):
    axes[0].annotate(f"{y/1000:.0f}k", (x, y),
                     textcoords="offset points", xytext=(0, 8),
                     ha="center", fontsize=8)

axes[1].errorbar(concs, lat_p99, yerr=lat_p99s, marker="s", lw=2,
                 capsize=4, color="#9C27B0")
axes[1].set_xlabel("Concurrent loader threads")
axes[1].set_ylabel("Per-load p99 latency (ms)")
axes[1].set_title("(b) D2 — Per-load latency vs concurrency")
axes[1].grid(alpha=0.3)
for x, y in zip(concs, lat_p99):
    axes[1].annotate(f"{y:.0f}", (x, y),
                     textcoords="offset points", xytext=(0, 8),
                     ha="center", fontsize=8)
plt.tight_layout()
plt.savefig(FIG_DIR / "eval_doris_conc.pdf")
plt.savefig(FIG_DIR / "eval_doris_conc.png", dpi=110)
plt.close()
print("Saved eval_doris_conc.pdf")
