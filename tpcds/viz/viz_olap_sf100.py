#!/usr/bin/env python3
"""
The SF=100 serving-layer study figures (thesis Ch. 5, serving-storage.tex).

Reads the raw per-query CSVs vendored in tpcds/results/sf100/ (one per engine x codec,
118 rows each, 3 executions per query) and reports them against the **99 standard TPC-DS
query templates**:

  * templates q14/q23/q24/q39 each ship as two SQL statements; per template the wall time
    is the sum of both parts and the peak memory the max of both parts,
  * the 15 uniquely-named tpcds-v2.7.0 revisions are excluded (note that the plain q14 and
    q24 rows ARE v2.7.0 revisions: the base set uses q14a/q14b and q24a/q24b).

Writes PDF+PNG into thesis_report/graphics/OLAP/ (the fig_olap_* family) plus an audit CSV
into tpcds/results/tables/:

  fig_olap_query.pdf     total suite wall time per engine (log)
  fig_olap_mem_dist.pdf  per-query peak-memory distribution (log)
  fig_olap_pareto.pdf    worst-case query memory vs total query time (log-log)
  fig_olap_storage.pdf   on-disk footprint per engine

  uv run python tpcds/viz/viz_olap_sf100.py [--full-suite]

A third engine, ClickHouse, was measured in the same campaign and its raw CSVs are still
vendored alongside the others, but it is excluded from ENGINES: the thesis chapter reports
only the two-tier warehouse (Doris) against the lakehouse path (Iceberg/Spark). Re-add
"clickhouse" to ENGINES/LABEL/COLOR to bring it back.

--full-suite reports all 118 executed statements instead of the 99 templates; it exists to
check this script against the pre-2026-08 numbers of Table 5.3.1 and writes nothing.
"""
import argparse
import statistics
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent.parent.parent
SRC_DIR = ROOT / "tpcds" / "results" / "sf100"
FIG_DIR = ROOT / "thesis_report" / "graphics" / "OLAP"
CSV_DIR = ROOT / "tpcds" / "results" / "tables"
FIG_DIR.mkdir(parents=True, exist_ok=True)
CSV_DIR.mkdir(parents=True, exist_ok=True)

GIB = 2 ** 30

ENGINES = ["iceberg", "doris"]
CODECS = ["lz4"]
LABEL = {"iceberg": "Iceberg/Spark", "doris": "Doris"}
COLOR = {"iceberg": "#E25822", "doris": "#2E9BD6"}
CODEC_HATCH = {"lz4": "", "zstd": "//"}
CODEC_MARKER = {"lz4": "o", "zstd": "^"}

# The four spec templates that ship as two statements each.
SPLIT = {14: ["q14a", "q14b"], 23: ["q23a", "q23b"],
         24: ["q24a", "q24b"], 39: ["q39a", "q39b"]}
# The 15 tpcds-v2.7.0 revisions carried by the TPCDS_PySpark resource set.
V27 = {"q5a", "q10a", "q14", "q18a", "q22a", "q24", "q27a", "q35a", "q36a",
       "q51a", "q67a", "q70a", "q77a", "q80a", "q86a"}

SOURCE_PARQUET_GIB = 32.22   # the source Parquet snapshot the three engines were loaded from

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10, "legend.fontsize": 9,
    "xtick.labelsize": 9, "ytick.labelsize": 9, "figure.dpi": 120, "savefig.dpi": 150,
    "savefig.bbox": "tight", "pdf.fonttype": 42,
})


def _save(fig, name):
    plt.tight_layout()
    fig.savefig(FIG_DIR / f"{name}.pdf"); fig.savefig(FIG_DIR / f"{name}.png", dpi=110)
    plt.close(fig); print(f"Saved {name}.pdf")


def read_raw(engine, codec):
    """{query_id: (elapsed_s, max_peak_bytes, median_peak_bytes)} straight from the CSV.

    The Spark/Iceberg runs were captured with the Spark metrics schema, which has one
    already-aggregated row per query rather than the median/max columns of the Doris and
    ClickHouse harness.
    """
    df = pd.read_csv(SRC_DIR / f"{engine}_{codec}.csv")
    if engine == "iceberg":
        t, mx, md = "elapsed_time_seconds", "peakExecutionMemory", "peakExecutionMemory"
    else:
        t, mx, md = ("median_elapsed_time_seconds", "max_peak_memory_bytes",
                     "median_peak_memory_bytes")
    return {r["query"]: (float(r[t]), float(r[mx]), float(r[md]))
            for _, r in df.iterrows()}


def per_query(engine, codec, full_suite=False):
    """Per-query (elapsed_s, max_peak_gib, median_peak_gib), keyed by template."""
    raw = read_raw(engine, codec)
    if full_suite:
        return {q: (v[0], v[1] / GIB, v[2] / GIB) for q, v in raw.items()}
    out = {}
    for n in range(1, 100):
        parts = SPLIT.get(n, [f"q{n}"])
        assert all(p in raw for p in parts), f"{engine}/{codec}: missing {parts}"
        assert not (set(parts) & V27), f"{engine}/{codec}: v2.7.0 leaked into q{n}"
        out[f"q{n}"] = (sum(raw[p][0] for p in parts),
                        max(raw[p][1] for p in parts) / GIB,
                        max(raw[p][2] for p in parts) / GIB)
    return out


def storage_gib():
    df = pd.read_csv(SRC_DIR / "pandas_storage_totals.csv")
    return {(r["platform"], r["codec"]): float(r["disk_size_bytes"]) / GIB
            for _, r in df.iterrows()}


def summarise(full_suite=False):
    disk = storage_gib()
    rows = []
    for eng in ENGINES:
        for codec in CODECS:
            q = per_query(eng, codec, full_suite)
            t = [v[0] for v in q.values()]
            mx = [v[1] for v in q.values()]
            md = [v[2] for v in q.values()]
            rows.append({
                "engine": eng, "codec": codec, "n_queries": len(q),
                "total_s": sum(t), "mean_s": sum(t) / len(t),
                "median_s": statistics.median(t),
                "max_peak_gib": max(mx), "median_peak_gib": statistics.median(md),
                "disk_gib": disk[(eng, codec)],
            })
    return pd.DataFrame(rows)


def fig_query(summary, nq):
    fig, ax = plt.subplots(figsize=(7, 4))
    x = np.arange(len(ENGINES)); w = 0.5
    vals = [summary.query("engine == @e")["total_s"].iloc[0] for e in ENGINES]
    bars = ax.bar(x, vals, w, color=[COLOR[e] for e in ENGINES], edgecolor="black")
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.0f}s",
                ha="center", va="bottom", fontsize=8)
    ax.set_yscale("log")
    ax.set_xticks(x); ax.set_xticklabels([LABEL[e] for e in ENGINES])
    ax.set_ylabel(f"Total wall time, {nq} TPC-DS queries (s, log)")
    ax.set_title("TPC-DS SF=100 query workload: total wall time (80c / 256 GiB, lz4)")
    ax.grid(axis="y", ls=":", alpha=0.5)
    _save(fig, "fig_olap_query")


def fig_mem_dist(nq, full_suite):
    """Per-query peak memory under lz4. Uses the per-query median over the 3 executions."""
    data = [[v[2] for v in per_query(e, "lz4", full_suite).values()] for e in ENGINES]
    fig, ax = plt.subplots(figsize=(7, 4))
    bp = ax.boxplot(data, patch_artist=True, widths=0.5,
                    medianprops=dict(color="black"),
                    flierprops=dict(marker="o", markersize=4, markerfacecolor="grey",
                                    markeredgecolor="grey", alpha=0.6))
    for patch, e in zip(bp["boxes"], ENGINES):
        patch.set_facecolor(COLOR[e]); patch.set_edgecolor("black")
    for i, vals in enumerate(data, start=1):
        med = statistics.median(vals)
        ax.text(i, med, f"{med:.1f}", ha="center", va="center", fontsize=8)
    ax.set_yscale("log")
    ax.set_xticklabels([LABEL[e] for e in ENGINES])
    ax.set_ylabel("Per-query peak memory (GiB, log)")
    ax.set_title(f"Per-query peak-memory distribution: {nq} TPC-DS queries (lz4)")
    ax.grid(axis="y", ls=":", alpha=0.5)
    _save(fig, "fig_olap_mem_dist")


def fig_pareto(summary):
    fig, ax = plt.subplots(figsize=(6, 4.2))
    for eng in ENGINES:
        r = summary.query("engine == @eng").iloc[0]
        ax.scatter(r["max_peak_gib"], r["total_s"], s=110, zorder=3,
                   color=COLOR[eng], edgecolor="black", marker="o")
        ax.annotate(LABEL[eng], (r["max_peak_gib"], r["total_s"]),
                    textcoords="offset points", xytext=(0, 14), fontsize=10,
                    ha="center")
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.margins(x=0.18, y=0.18)
    ax.set_xlabel("Peak single-query memory (GiB)")
    ax.set_ylabel("Total query wall time (s)")
    ax.set_title("Query cost frontier: lower-left is better")
    ax.grid(ls=":", alpha=0.5)
    _save(fig, "fig_olap_pareto")


def fig_storage(summary):
    fig, ax = plt.subplots(figsize=(7, 4))
    x = np.arange(len(ENGINES)); w = 0.5
    vals = [summary.query("engine == @e")["disk_gib"].iloc[0] for e in ENGINES]
    bars = ax.bar(x, vals, w, color=[COLOR[e] for e in ENGINES], edgecolor="black")
    for b, v in zip(bars, vals):
        ax.text(b.get_x() + b.get_width() / 2, v, f"{v:.1f}",
                ha="center", va="bottom", fontsize=8)
    ax.axhline(SOURCE_PARQUET_GIB, ls="--", color="grey", lw=1)
    ax.text(len(ENGINES) - 1, SOURCE_PARQUET_GIB * 0.94, "source Parquet",
            va="top", ha="center", fontsize=8, color="grey")
    ax.set_ylim(0, SOURCE_PARQUET_GIB * 1.12)
    ax.set_xticks(x); ax.set_xticklabels([LABEL[e] for e in ENGINES])
    ax.set_ylabel("On-disk footprint (GiB)")
    ax.set_title("TPC-DS SF=100 materialised table size (959 M rows, lz4)")
    ax.grid(axis="y", ls=":", alpha=0.5)
    _save(fig, "fig_olap_storage")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--full-suite", action="store_true",
                    help="report all 118 executed statements; prints only, writes nothing")
    args = ap.parse_args()

    summary = summarise(args.full_suite)
    nq = int(summary["n_queries"].iloc[0])
    print(summary.to_string(index=False, float_format=lambda v: f"{v:.2f}"))

    if args.full_suite:
        print("\n--full-suite: cross-check mode, no figures or CSV written.")
        return

    out = CSV_DIR / "olap_sf100_99q.csv"
    summary.to_csv(out, index=False)
    print(f"\nWrote {out}")

    fig_query(summary, nq)
    fig_mem_dist(nq, args.full_suite)
    fig_pareto(summary)
    fig_storage(summary)


if __name__ == "__main__":
    main()
