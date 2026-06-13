#!/usr/bin/env python3
"""Aggregate K5 (acks) + K6 (compression) perf runs -> medians + a figure.
Reads results/kafka/k56_<acks>_<comp>_r<rep>.csv (one perf record each).
Prints LaTeX-ready medians; writes graphics/Evaluation/eval_kafka_compression.pdf.
"""
import csv, glob, statistics as st
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

RES = "/home/stackie/DATN/results/kafka"
OUT = "/home/stackie/DATN/thesis_report/graphics/Evaluation"

def load_all():
    rows = []
    for f in glob.glob(f"{RES}/k56_*.csv"):
        with open(f) as fh:
            for r in csv.DictReader(fh):
                rows.append(r)
    return rows

def med(rows, key):
    vals = [float(r[key]) for r in rows if r.get(key) not in (None, "", "-")]
    return st.median(vals) if vals else float("nan")

def group(rows, acks=None, comp=None):
    out = []
    for r in rows:
        if acks is not None and r.get("acks") != acks: continue
        if comp is not None and r.get("compression") != comp: continue
        out.append(r)
    return out

def main():
    rows = load_all()
    print(f"loaded {len(rows)} runs")
    # K5: acks 1 vs all (zstd)
    print("\n=== K5 acks (zstd, 30k target) ===")
    print(f"{'acks':>5} {'n':>2} {'rps':>9} {'MB/s':>7} {'p50':>6} {'p99':>7} {'under_rep_max':>13}")
    k5 = {}
    for a in ["1", "all"]:
        g = group(rows, acks=a, comp="zstd")
        if not g: continue
        ur = max(float(r["under_replicated"]) for r in g if r.get("under_replicated") not in ("","-",None))
        k5[a] = dict(n=len(g), rps=med(g,"actual_rps"), mbps=med(g,"actual_mbps"),
                     p50=med(g,"lat_p50_ms"), p99=med(g,"lat_p99_ms"), ur=ur)
        print(f"{a:>5} {len(g):>2} {k5[a]['rps']:>9.0f} {k5[a]['mbps']:>7.2f} "
              f"{k5[a]['p50']:>6.0f} {k5[a]['p99']:>7.0f} {ur:>13.0f}")
    # K6: compression (acks=1)
    print("\n=== K6 compression (acks=1, 30k target) ===")
    print(f"{'comp':>7} {'n':>2} {'rps':>9} {'MB/s':>7} {'p50':>6} {'p99':>7}")
    comps = ["none","snappy","lz4","zstd"]
    k6 = {}
    for c in comps:
        g = group(rows, acks="1", comp=c)
        if not g: continue
        k6[c] = dict(n=len(g), rps=med(g,"actual_rps"), mbps=med(g,"actual_mbps"),
                     p50=med(g,"lat_p50_ms"), p99=med(g,"lat_p99_ms"))
        print(f"{c:>7} {len(g):>2} {k6[c]['rps']:>9.0f} {k6[c]['mbps']:>7.2f} "
              f"{k6[c]['p50']:>6.0f} {k6[c]['p99']:>7.0f}")

    # Figure: latency is the differentiator at this offered rate (throughput
    # uniform = all sustain 30k, 0 lag). Left: K6 codec p50/p99; right: K5 acks.
    cc = [c for c in comps if c in k6]
    if cc:
        import numpy as np
        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9, 3.8))
        w = 0.38
        # K6 codec latency
        x = np.arange(len(cc))
        ax1.bar(x - w/2, [k6[c]["p50"] for c in cc], w, label="p50",
                color="#90CAF9", edgecolor="black", linewidth=0.6)
        ax1.bar(x + w/2, [k6[c]["p99"] for c in cc], w, label="p99",
                color="#1565C0", edgecolor="black", linewidth=0.6)
        for i,c in enumerate(cc):
            ax1.text(i+w/2, k6[c]["p99"], f"{k6[c]['p99']:.0f}", ha="center", va="bottom", fontsize=8)
        ax1.set_xticks(x); ax1.set_xticklabels(cc)
        ax1.set_ylabel("Producer latency (ms)")
        ax1.set_title("K4 — codec (acks=1)")
        ax1.legend(); ax1.grid(axis="y", ls=":", alpha=0.5)
        # K5 acks latency
        aa = [a for a in ["1","all"] if a in k5]
        xa = np.arange(len(aa))
        ax2.bar(xa - w/2, [k5[a]["p50"] for a in aa], w, label="p50",
                color="#A5D6A7", edgecolor="black", linewidth=0.6)
        ax2.bar(xa + w/2, [k5[a]["p99"] for a in aa], w, label="p99",
                color="#2E7D32", edgecolor="black", linewidth=0.6)
        for i,a in enumerate(aa):
            ax2.text(i+w/2, k5[a]["p99"], f"{k5[a]['p99']:.0f}", ha="center", va="bottom", fontsize=8)
        ax2.set_xticks(xa); ax2.set_xticklabels([f"acks={a}" for a in aa])
        ax2.set_ylabel("Producer latency (ms)")
        ax2.set_title("K3 — durability (zstd)")
        ax2.legend(); ax2.grid(axis="y", ls=":", alpha=0.5)
        fig.suptitle("Durability and codec cost at 30k target rps, 300 B payload "
                     "(all sustain target, 0 lag, 0 under-replicated)")
        fig.tight_layout()
        fig.savefig(f"{OUT}/eval_kafka_durability_codec.pdf")
        print(f"\nwrote {OUT}/eval_kafka_durability_codec.pdf")

if __name__ == "__main__":
    main()
