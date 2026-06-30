#!/usr/bin/env python3
"""
Lambda-vs-Lakehouse platform figures from ufms.platform_results.

Reads the per-run rows loaded by bench/load_platform_results.py, aggregates to
mean +/- sd per cell (same pattern as bench/viz_thesis.py over bench_results), and
writes PDF + PNG into thesis_report/graphics/Platform/, one figure per axis:

  eval_platform_throughput.pdf   Axis 1   sustained write_rps vs input rate
  eval_platform_freshness.pdf    Axis 1   freshness p50/p95/p99 (the warehouse vs lakehouse separator)
  eval_platform_query.pdf        Axis 2   query latency cold vs under-write, per query
  eval_platform_footprint.pdf    Axis 3   on-disk footprint + metadata overhead per codec
  eval_platform_recovery.pdf     Axis 4   recovery time + throughput drop per fault

Underlying numeric tables are also dumped to results/platform_tables/ for traceability.

  uv run python bench/viz_platform.py                 # all rows
  uv run python bench/viz_platform.py --run-prefix plat_
"""
import argparse
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pymysql

sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "Platform"
CSV_DIR = ROOT / "results" / "platform_tables"
FIG_DIR.mkdir(parents=True, exist_ok=True)
CSV_DIR.mkdir(parents=True, exist_ok=True)

# warehouse (Lambda/Doris) vs lakehouse (Iceberg); engine distinguishes the feeder
SINK_COLORS = {"doris": "#E25822", "iceberg": "#2ca02c"}
ENGINE_HATCH = {"spark": "", "flink": "//"}
LABEL = {"doris": "Doris (two-tier)", "iceberg": "Iceberg (lakehouse)"}

plt.rcParams.update({
    "font.size":        10,
    "axes.titlesize":   11,
    "axes.labelsize":   10,
    "legend.fontsize":  9,
    "xtick.labelsize":  9,
    "ytick.labelsize":  9,
    "figure.dpi":       120,
    "savefig.dpi":      150,
    "savefig.bbox":     "tight",
    "pdf.fonttype":     42,
})


def fetch_df(run_prefix: str = "") -> pd.DataFrame:
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB)
    where = "WHERE run_id LIKE %(p)s" if run_prefix else ""
    df = pd.read_sql(f"SELECT * FROM platform_results {where}", conn,
                     params={"p": f"{run_prefix}%"} if run_prefix else {})
    conn.close()
    return df


def _save(fig, name):
    plt.tight_layout()
    fig.savefig(FIG_DIR / f"{name}.pdf")
    fig.savefig(FIG_DIR / f"{name}.png", dpi=110)
    plt.close(fig)
    print(f"Saved {name}.pdf")


def _leg(sink, engine):
    return f"{LABEL.get(sink, sink)} / {engine}"


# ── Axis 1: throughput vs rate ───────────────────────────────────────────────────
def fig_throughput(df):
    d = df[df["write_rps"].notna() & df["rate_rps"].notna()]
    if d.empty:
        print("[viz] no throughput rows; skip"); return
    g = (d.groupby(["sink", "engine", "rate_rps"])["write_rps"]
         .agg(["mean", "std", "count"]).reset_index())
    g.to_csv(CSV_DIR / "platform_throughput.csv", index=False)
    fig, ax = plt.subplots(figsize=(7, 4))
    for (sink, eng), sub in g.groupby(["sink", "engine"]):
        sub = sub.sort_values("rate_rps")
        ax.errorbar(sub["rate_rps"] / 1000, sub["mean"] / 1000,
                    yerr=(sub["std"].fillna(0)) / 1000, marker="o", capsize=3,
                    color=SINK_COLORS.get(sink, "#555"),
                    linestyle="--" if eng == "flink" else "-",
                    label=_leg(sink, eng))
    lims = [0, max(g["rate_rps"].max() / 1000 * 1.05, 1)]
    ax.plot(lims, lims, color="grey", lw=0.8, alpha=0.6, label="input = output")
    ax.set_xlabel("Input rate (K events/s)")
    ax.set_ylabel("Sustained write rate (K rows/s)")
    ax.set_title("Axis 1: ingest throughput vs input rate")
    ax.grid(alpha=0.3); ax.legend()
    _save(fig, "eval_platform_throughput")


# ── Axis 1: freshness ────────────────────────────────────────────────────────────
def fig_freshness(df):
    d = df[df["freshness_p95_ms"].notna()]
    if d.empty:
        print("[viz] no freshness rows; skip"); return
    g = (d.groupby(["sink", "engine"])[["freshness_p50_ms", "freshness_p95_ms",
         "freshness_p99_ms"]].mean().reset_index())
    g.to_csv(CSV_DIR / "platform_freshness.csv", index=False)
    cells = [f"{s}/{e}" for s, e in zip(g["sink"], g["engine"])]
    x = np.arange(len(cells)); w = 0.26
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, (col, lab) in enumerate([("freshness_p50_ms", "p50"),
                                    ("freshness_p95_ms", "p95"),
                                    ("freshness_p99_ms", "p99")]):
        ax.bar(x + (i - 1) * w, g[col], w, label=lab)
    ax.set_xticks(x); ax.set_xticklabels(cells)
    ax.set_ylabel("Freshness (ms, lower = fresher)")
    ax.set_title("Axis 1: end-to-end freshness (emit -> visible)")
    ax.grid(alpha=0.3, axis="y"); ax.legend(title="percentile")
    _save(fig, "eval_platform_freshness")


# ── Axis 2: query latency cold vs under-write ───────────────────────────────────
def fig_query(df):
    d = df[df["query_id"].notna() & df["query_mean_ms"].notna()]
    if d.empty:
        print("[viz] no query rows; skip"); return
    d = d.copy()
    d["uw_ms"] = d["query_mean_ms"] + d["query_delta_uw_ms"].fillna(0)
    g = (d.groupby(["sink", "query_id"])[["query_mean_ms", "uw_ms"]].mean().reset_index())
    g.to_csv(CSV_DIR / "platform_query.csv", index=False)
    qids = sorted(g["query_id"].unique())
    sinks = sorted(g["sink"].unique())
    x = np.arange(len(qids)); w = 0.8 / max(len(sinks), 1)
    fig, ax = plt.subplots(figsize=(7.5, 4))
    for i, sink in enumerate(sinks):
        sub = g[g["sink"] == sink].set_index("query_id").reindex(qids)
        off = (i - (len(sinks) - 1) / 2) * w
        ax.bar(x + off, sub["query_mean_ms"], w, color=SINK_COLORS.get(sink, "#555"),
               label=f"{LABEL.get(sink, sink)} (cold)")
        ax.bar(x + off, sub["uw_ms"] - sub["query_mean_ms"], w,
               bottom=sub["query_mean_ms"], color=SINK_COLORS.get(sink, "#555"),
               alpha=0.4, label=f"{LABEL.get(sink, sink)} (under-write)")
    ax.set_xticks(x); ax.set_xticklabels(qids)
    ax.set_yscale("log"); ax.set_ylabel("Query latency (ms, log)")
    ax.set_title("Axis 2: query latency, cold + under-write penalty")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_query")


# ── Axis 3: storage footprint + metadata overhead (raw vs maintained) ────────────
def fig_footprint(df):
    d = df[df["footprint_gib"].notna()]
    if d.empty:
        print("[viz] no footprint rows; skip"); return
    want = ["footprint_gib", "meta_overhead_pct", "compression_ratio", "snapshots",
            "footprint_gib_maintained", "meta_overhead_pct_maintained",
            "compression_ratio_maintained", "snapshots_maintained"]
    have = [c for c in want if c in d.columns]
    g = d.groupby(["sink", "engine", "codec"])[have].mean().reset_index()
    # maintained falls back to raw when absent (Doris: internal compaction, no table-format
    # metadata; older rows predating the raw/maintained split)
    for raw, mnt in [("footprint_gib", "footprint_gib_maintained"),
                     ("meta_overhead_pct", "meta_overhead_pct_maintained"),
                     ("compression_ratio", "compression_ratio_maintained"),
                     ("snapshots", "snapshots_maintained")]:
        if mnt not in g.columns:
            g[mnt] = np.nan
        if raw not in g.columns:
            g[raw] = np.nan
        g[mnt] = g[mnt].fillna(g[raw])
    g.to_csv(CSV_DIR / "platform_footprint.csv", index=False)
    cells = [f"{s}/{e}\n{c}" for s, e, c in zip(g["sink"], g["engine"], g["codec"])]
    x = np.arange(len(cells)); w = 0.38
    # sink stores windowed H3-cell aggregates -> sub-GiB; show MiB for readability.
    # each bar stacks data files + table-format metadata (metadata = data * overhead%).
    series = [("raw", "footprint_gib", "meta_overhead_pct", "snapshots", -w / 2, 1.0, None),
              ("maintained", "footprint_gib_maintained", "meta_overhead_pct_maintained",
               "snapshots_maintained", w / 2, 0.55, "//")]
    fig, ax = plt.subplots(figsize=(8.5, 4.3))
    for lab, fcol, mcol, scol, off, alpha, hatch in series:
        data_mib = g[fcol] * 1024.0
        meta_mib = data_mib * g[mcol].fillna(0) / 100.0
        ax.bar(x + off, data_mib, w, alpha=alpha, edgecolor="black", linewidth=0.4,
               color=[SINK_COLORS.get(s, "#555") for s in g["sink"]],
               label=f"data files ({lab})")
        ax.bar(x + off, meta_mib, w, bottom=data_mib, color="#333", alpha=alpha,
               hatch=hatch, label=f"table-format metadata ({lab})")
        for xi, (tot, sn) in enumerate(zip(data_mib + meta_mib, g[scol])):
            if sn == sn:                                     # not NaN
                ax.text(xi + off, tot, f"{int(round(sn))}", ha="center", va="bottom",
                        fontsize=7, color="#222")
    ax.set_xticks(x); ax.set_xticklabels(cells, fontsize=8)
    ax.set_ylabel("On-disk size (MiB): data files + table-format metadata")
    ax.set_title("Axis 3: storage footprint, raw vs maintained "
                 "(number above bar = snapshot count)")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=7, ncol=2)
    _save(fig, "eval_platform_footprint")


# ── Axis 4: fault recovery ───────────────────────────────────────────────────────
def fig_recovery(df):
    d = df[df["fault"].notna() & (df["recovery_s"].notna() | df["tput_drop_pct"].notna())]
    if d.empty:
        print("[viz] no fault rows; skip"); return
    g = (d.groupby(["sink", "engine", "fault"])[["recovery_s", "tput_drop_pct"]]
         .mean().reset_index())
    g.to_csv(CSV_DIR / "platform_recovery.csv", index=False)
    cells = [f"{s}/{e}\n{flt}" for s, e, flt in zip(g["sink"], g["engine"], g["fault"])]
    x = np.arange(len(cells))
    fig, ax = plt.subplots(figsize=(8, 4))
    ax.bar(x, g["recovery_s"], 0.6, color=[SINK_COLORS.get(s, "#555") for s in g["sink"]],
           label="recovery time (s)")
    ax.set_xticks(x); ax.set_xticklabels(cells, fontsize=8)
    ax.set_ylabel("Recovery time (s)")
    ax2 = ax.twinx()
    ax2.plot(x, g["tput_drop_pct"], "kD--", label="throughput drop (%)")
    ax2.set_ylabel("Throughput drop (%)")
    ax.set_title("Axis 4: fault recovery per injected fault")
    ax.grid(alpha=0.3, axis="y")
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, fontsize=8)
    _save(fig, "eval_platform_recovery")


def main():
    ap = argparse.ArgumentParser(description="Lambda-vs-Lakehouse platform figures")
    ap.add_argument("--run-prefix", default="", help="restrict to run_id LIKE '<prefix>%%'")
    args = ap.parse_args()
    df = fetch_df(args.run_prefix)
    if df.empty:
        print("No platform_results rows found; run the harness + load_platform_results.py first.")
        return
    # coerce numerics
    for c in df.columns:
        if c not in ("run_id", "arch", "sink", "engine", "codec", "fault",
                     "schema_mode", "slice", "query_id", "commit_hash", "notes", "ts"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    print(f"Loaded {len(df)} platform_results rows "
          f"(sinks={sorted(df.sink.dropna().unique())}).")
    fig_throughput(df)
    fig_freshness(df)
    fig_query(df)
    fig_footprint(df)
    fig_recovery(df)
    print(f"Figures -> {FIG_DIR}\nTables -> {CSV_DIR}")


if __name__ == "__main__":
    main()
