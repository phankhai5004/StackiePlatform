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

Rows carry a `dataset` dim (aggregated = windowed H3-cell output, raw = event pass-through).
The five figures above are built from the aggregated rows; the raw runs (rawplat_/rawstatic_)
get their own eval_platform_{throughput,freshness,query,footprint}_raw variants, and the
raw-vs-aggregated head-to-head table (results/platform_tables/raw_vs_aggregated_headtohead.csv)
is regenerated from platform_results (spark legs, zstd, identical shared datasets).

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
SINK_COLORS = {"doris": "#2ca02c", "iceberg": "#1f77b4"}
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
def fig_throughput(df, suffix=""):
    d = df[df["write_rps"].notna() & df["rate_rps"].notna()]
    if d.empty:
        print(f"[viz] no throughput rows{suffix}; skip"); return
    g = (d.groupby(["sink", "engine", "rate_rps"])["write_rps"]
         .agg(["mean", "std", "count"]).reset_index())
    g.to_csv(CSV_DIR / f"platform_throughput{suffix}.csv", index=False)
    fig, ax = plt.subplots(figsize=(7, 4))
    for (sink, eng), sub in g.groupby(["sink", "engine"]):
        sub = sub.sort_values("rate_rps")
        ax.errorbar(sub["rate_rps"] / 1000, sub["mean"],
                    yerr=(sub["std"].fillna(0)), marker="o", capsize=3,
                    color=SINK_COLORS.get(sink, "#555"),
                    linestyle="--" if eng == "flink" else "-",
                    label=_leg(sink, eng))
    ax.set_yscale("symlog", linthresh=1)
    ax.set_xlabel("Input rate (K events/s)")
    if suffix == "_raw":
        # raw pass-through: 1 committed row per input event, so output IS comparable to
        # input; symlog keeps the doris/flink zero rows (broken connector) on-axis.
        ax.set_ylabel("Committed rows/s (raw events, symlog)")
        ax.set_title("Axis 1: sink commit rate vs input rate (raw event pass-through)")
    else:
        # The sink commits per-cell WINDOWED aggregates (~5k H3 cells per window), not one row
        # per event, so the committed-row rate is ~1e2 rows/s and is NOT comparable to the input
        # event rate (no input=output line). Log y so the doris-vs-iceberg gap and the collapse
        # at 100k (iceberg -> ~0) are both visible; symlog keeps the zero points on-axis.
        ax.set_ylabel("Committed rows/s (aggregated H3-cell windows, symlog)")
        ax.set_title("Axis 1: sink commit rate vs input rate (windowed aggregate output)")
    ax.grid(alpha=0.3, which="both"); ax.legend()
    _save(fig, f"eval_platform_throughput{suffix}")


# ── Axis 1: freshness ────────────────────────────────────────────────────────────
def fig_freshness(df, suffix=""):
    d = df[df["freshness_p95_ms"].notna()]
    if d.empty:
        print(f"[viz] no freshness rows{suffix}; skip"); return
    g = (d.groupby(["sink", "engine"])[["freshness_p50_ms", "freshness_p95_ms",
         "freshness_p99_ms"]].mean().reset_index())
    g.to_csv(CSV_DIR / f"platform_freshness{suffix}.csv", index=False)
    cells = [f"{s}/{e}" for s, e in zip(g["sink"], g["engine"])]
    x = np.arange(len(cells)); w = 0.26
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, (col, lab) in enumerate([("freshness_p50_ms", "p50"),
                                    ("freshness_p95_ms", "p95"),
                                    ("freshness_p99_ms", "p99")]):
        ax.bar(x + (i - 1) * w, g[col], w, label=lab)
    ax.set_xticks(x); ax.set_xticklabels(cells)
    ax.set_ylabel("Freshness (ms, lower = fresher)")
    note = " (raw event pass-through)" if suffix == "_raw" else ""
    ax.set_title(f"Axis 1: end-to-end freshness (emit -> visible){note}")
    ax.grid(alpha=0.3, axis="y"); ax.legend(title="percentile")
    _save(fig, f"eval_platform_freshness{suffix}")


# ── Axis 2: query latency cold vs under-write ───────────────────────────────────
def fig_query(df, suffix=""):
    d = df[df["query_id"].notna() & df["query_mean_ms"].notna()]
    if d.empty:
        print(f"[viz] no query rows{suffix}; skip"); return
    d = d.copy()
    # the raw static bench only measured cold; skip the under-write overlay there
    have_uw = d["query_delta_uw_ms"].notna().any()
    d["uw_ms"] = d["query_mean_ms"] + d["query_delta_uw_ms"].fillna(0)
    g = (d.groupby(["sink", "query_id"])[["query_mean_ms", "uw_ms"]].mean().reset_index())
    g.to_csv(CSV_DIR / f"platform_query{suffix}.csv", index=False)
    qids = sorted(g["query_id"].unique())
    sinks = sorted(g["sink"].unique())
    x = np.arange(len(qids)); w = 0.8 / max(len(sinks), 1)
    fig, ax = plt.subplots(figsize=(7.5, 4))
    for i, sink in enumerate(sinks):
        sub = g[g["sink"] == sink].set_index("query_id").reindex(qids)
        off = (i - (len(sinks) - 1) / 2) * w
        ax.bar(x + off, sub["query_mean_ms"], w, color=SINK_COLORS.get(sink, "#555"),
               label=f"{LABEL.get(sink, sink)} (cold)")
        if have_uw:
            ax.bar(x + off, sub["uw_ms"] - sub["query_mean_ms"], w,
                   bottom=sub["query_mean_ms"], color=SINK_COLORS.get(sink, "#555"),
                   alpha=0.4, label=f"{LABEL.get(sink, sink)} (under-write)")
    ax.set_xticks(x); ax.set_xticklabels(qids)
    ax.set_yscale("log"); ax.set_ylabel("Query latency (ms, log)")
    if suffix == "_raw":
        ax.set_title("Axis 2: query latency on the raw event table (cold)")
    elif suffix == "_raw_uw":
        ax.set_title("Axis 2: raw query latency, cold + penalty under live 10K/s ingest")
    else:
        ax.set_title("Axis 2: query latency, cold + under-write penalty")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, f"eval_platform_query{suffix}")


# ── Axis 3: storage footprint + metadata overhead (raw vs maintained) ────────────
def fig_footprint(df, suffix=""):
    d = df[df["footprint_gib"].notna()]
    if d.empty:
        print(f"[viz] no footprint rows{suffix}; skip"); return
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
    g.to_csv(CSV_DIR / f"platform_footprint{suffix}.csv", index=False)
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
    if suffix == "_raw":
        ax.set_title("Axis 3: storage footprint, raw event table "
                     "(number above bar = snapshot count)")
    else:
        ax.set_title("Axis 3: storage footprint, raw vs maintained "
                     "(number above bar = snapshot count)")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=7, ncol=2)
    _save(fig, f"eval_platform_footprint{suffix}")


# ── Axis 4: fault recovery ───────────────────────────────────────────────────────
def fig_recovery(df, suffix=""):
    # keep every fault cell, even when recovery_s is null: a sink that never returns to
    # 90% baseline within the observation window (e.g. Iceberg after a broker/TM kill) is
    # itself the finding, so it must show up annotated rather than be silently dropped.
    d = df[df["fault"].notna()]
    if d.empty:
        print("[viz] no fault rows; skip"); return
    cols = ["recovery_s", "tput_drop_pct"]
    for extra in ("max_freshness_spike_ms", "commit_stall_s",
                  "missing_rows", "duplicate_rows"):
        if extra in d.columns and d[extra].notna().any():
            cols.append(extra)
    g = d.groupby(["sink", "engine", "fault"])[cols].mean().reset_index()
    g.to_csv(CSV_DIR / f"platform_recovery{suffix}.csv", index=False)
    cells = [f"{s}/{e}\n{flt}" for s, e, flt in zip(g["sink"], g["engine"], g["fault"])]
    x = np.arange(len(cells))
    fig, ax = plt.subplots(figsize=(8.5, 4))
    rec = g["recovery_s"]
    ax.bar(x, rec.fillna(0), 0.6, color=[SINK_COLORS.get(s, "#555") for s in g["sink"]],
           label="recovery time (s)")
    # annotate cells that never recovered within the window
    top = (rec.max() if rec.notna().any() else 1) or 1
    for xi, v in zip(x, rec):
        if v != v:                                       # NaN -> no recovery measured
            ax.text(xi, top * 0.02, "no recovery\nin window", ha="center", va="bottom",
                    fontsize=7, rotation=90, color="#900")
    ax.set_xticks(x); ax.set_xticklabels(cells, fontsize=8)
    ax.set_ylabel("Recovery time (s)")
    ax2 = ax.twinx()
    ax2.plot(x, g["tput_drop_pct"], "kD--", label="throughput drop (%)")
    ax2.set_ylabel("Throughput drop (%)")
    shape = "raw pass-through" if suffix == "_raw" else "aggregated shape"
    ax.set_title(f"Axis 4: fault recovery per injected fault ({shape})")
    ax.grid(alpha=0.3, axis="y")
    h1, l1 = ax.get_legend_handles_labels(); h2, l2 = ax2.get_legend_handles_labels()
    ax.legend(h1 + h2, l1 + l2, fontsize=8)
    _save(fig, f"eval_platform_recovery{suffix}")


# ── Axis 4b: schema evolution ────────────────────────────────────────────────────
def fig_schema(df):
    """ALTER ADD COLUMN latency across the size x cadence 2x2 (rawlz4* schema runs), so
    Doris's flat light schema change contrasts with Iceberg's metadata cost that grows with
    table size (more manifests to rewrite). Reader downtime is ~0 on both (stated in prose),
    so it is not drawn."""
    d = df[df["schema_change_ms"].notna()].copy()
    if d.empty:
        print("[viz] no schema-evolution rows; skip"); return
    pts = {}
    for fp_pref, _q, _lab in SCALE_SETS:
        sub = d[d["run_id"].str.startswith(f"{fp_pref}_schema")]
        if not sub.empty:
            pts[fp_pref] = {"ms": sub.groupby("sink")["schema_change_ms"].mean(),
                            "dt": sub.groupby("sink")["reader_downtime_s"].mean()}
    if not pts:
        print("[viz] no 2x2 schema rows; skip fig_schema"); return
    prefs = [p for p, _q, _l in SCALE_SETS if p in pts]
    labels = [l for p, _q, l in SCALE_SETS if p in pts]
    recs = [{"dataset": p, "sink": s,
             "schema_change_ms": round(pts[p]["ms"][s], 1),
             "reader_downtime_s": round(float(pts[p]["dt"].get(s, 0.0)), 3)}
            for p in prefs for s in pts[p]["ms"].index]
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_schema.csv", index=False)

    x = np.arange(len(prefs)); w = 0.35
    fig, ax = plt.subplots(figsize=(8, 4))
    for i, sink in enumerate(("doris", "iceberg")):
        vals = [pts[p]["ms"].get(sink, np.nan) for p in prefs]
        ax.bar(x + (i - 0.5) * w, vals, w, color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, vals):
            if v == v:
                ax.text(xi, v, f"{v:.0f}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x); ax.set_xticklabels(labels, fontsize=8)
    ax.set_ylabel("ALTER ADD COLUMN latency (ms, log)")
    ax.set_yscale("log")
    ax.set_title("Axis 4b: online schema evolution (add nullable column)")
    ax.grid(alpha=0.3, axis="y", which="both"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_schema")


# ── scale + composition validity: raw static axes across a size x composition 2x2 ─
# Four whole-vehicle band slices -- {dense,sparse} composition x {1M,10M} rows, built by
# build_shared_dataset.py --stage raw_band. Fully crossed, so composition at a fixed size
# (dense-1M vs sparse-1M; dense-10M vs sparse-10M) and size at a fixed composition
# (dense-1M vs dense-10M; sparse-1M vs sparse-10M) each read independently. Footprint
# follows composition (doris swings with value repetition, parquet stable); query follows
# neither (gap structural). Both from the lz4 pass: footprint rawlz4*_fp_*, query
# rawlz4*_query_* (run_raw_fp_2x2.sh).
SCALE_SETS = [("rawlz4dense1m",   "rawlz4dense1m",   "dense\n1M"),
              ("rawlz4sparse1m",  "rawlz4sparse1m",  "sparse\n1M"),
              ("rawlz4dense10m",  "rawlz4dense10m",  "dense\n10M"),
              ("rawlz4sparse10m", "rawlz4sparse10m", "sparse\n10M")]


def fig_scale(df):
    """Left: footprint B/row per raw dataset (categorical: the composition story, lz4).
    Right: cold-query latency vs table size (dense vs 3.9M; the comp dataset has no
    query runs). Skips silently until the lz4 footprint runs exist."""
    d = df[df["engine"] == "spark"].copy()
    pts = {}
    for fp_pref, q_pref, _ in SCALE_SETS:
        fp = d[d["run_id"].str.startswith(f"{fp_pref}_fp") & d["bytes_per_row"].notna()]
        q = (d[d["run_id"].str.startswith(f"{q_pref}_query") & d["query_mean_ms"].notna()]
             if q_pref else d.iloc[0:0])
        if fp.empty:
            print(f"[viz] no {fp_pref} footprint rows; skip scale figure"); return
        pts[fp_pref] = {
            "rows": fp.groupby("sink")["rows_ingested"].max(),
            "bpr": fp.groupby("sink")["bytes_per_row"].mean(),
            "qms": q.groupby("sink")["query_mean_ms"].mean(),   # mean over Q1-Q3
        }
    recs = []
    for fp_pref, _, _ in SCALE_SETS:
        p = pts[fp_pref]
        for sink in p["bpr"].index:
            recs.append({"scale": fp_pref, "sink": sink,
                         "rows": int(p["rows"].get(sink, 0)),
                         "bytes_per_row": round(p["bpr"][sink], 1),
                         "query_mean_ms": round(p["qms"].get(sink, float("nan")), 1)})
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_scale.csv", index=False)

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(9.5, 3.8))
    # left: categorical composition/size bars
    x = np.arange(len(SCALE_SETS)); w = 0.35
    for i, sink in enumerate(("doris", "iceberg")):
        vals = [pts[pref]["bpr"].get(sink, np.nan) for pref, _, _ in SCALE_SETS]
        ax1.bar(x + (i - 0.5) * w, vals, w, color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, vals):
            if v == v:
                ax1.text(xi, v, f"{v:.1f}", ha="center", va="bottom", fontsize=8)
    ax1.set_xticks(x)
    ax1.set_xticklabels([lab for _, _, lab in SCALE_SETS], fontsize=8)
    ax1.set_ylabel("On-disk bytes/row (lz4)")
    ax1.set_title("Footprint per raw dataset (lz4)")
    ax1.grid(alpha=0.3, axis="y"); ax1.legend(fontsize=8)
    # right: query latency vs size (log-log), aggregated over composition per (sink,size)
    # -- the message is "gap robust to size", and composition barely moves query latency.
    SIZE_GROUPS = [("rawlz4dense1m", "rawlz4sparse1m"),
                   ("rawlz4dense10m", "rawlz4sparse10m")]
    for sink in ("doris", "iceberg"):
        xs, qms = [], []
        for prefs in SIZE_GROUPS:
            rws = [int(pts[p]["rows"].get(sink, 0)) for p in prefs]
            qs = [pts[p]["qms"].get(sink, np.nan) for p in prefs]
            if 0 in rws or any(q != q for q in qs):
                continue
            xs.append(float(np.mean(rws))); qms.append(float(np.mean(qs)))
        if len(xs) >= 2:
            ax2.plot(xs, qms, "o-", color=SINK_COLORS[sink], label=LABEL[sink])
    ax2.set_xscale("log"); ax2.set_yscale("log")
    ax2.set_xlabel("Raw table size (rows)")
    ax2.set_ylabel("Cold query latency (ms, mean Q1-Q3)")
    ax2.set_title("Query latency vs table size")
    ax2.grid(alpha=0.3, which="both"); ax2.legend(fontsize=8)
    _save(fig, "eval_platform_scale")


# ── longevity: maintenance debt over a long sustained ingest ─────────────────────
def fig_longevity():
    """Reads results/platform/rawlong_<sink>_spark_*/timeseries.csv directly (these are
    timeseries, not per-run summaries, so they never pass through platform_results --
    same pattern as viz_fault_recovery). Three panels: accumulation of table fragments
    (iceberg data files + snapshots, doris max rowset versions), bytes/row drift, and
    visibility age. Annotates the iceberg maintenance repayment from fp_before/after."""
    import glob as _glob
    runs = {}
    for sink in ("iceberg", "doris"):
        ds = sorted(_glob.glob(str(ROOT / "results" / "platform" /
                                   f"rawlong_{sink}_spark_*" / "timeseries.csv")))
        if ds:
            runs[sink] = pd.read_csv(ds[-1])
    if not runs:
        print("[viz] no rawlong timeseries; skip longevity figure"); return

    fig, (ax1, ax2, ax3) = plt.subplots(1, 3, figsize=(11.5, 3.6))
    for sink, ts in runs.items():
        t = ts["elapsed_s"] / 60.0
        c = SINK_COLORS[sink]
        lab = LABEL[sink]
        # doris's Version counter is cumulative publishes (a commit count, the analog of
        # iceberg snapshots); live rowsets are continuously compacted away and not
        # observable via SHOW TABLETS.
        frag_lab = "data files" if sink == "iceberg" else "tablet version (cum. commits)"
        ax1.plot(t, ts["files_or_versions"], "-", color=c, label=f"{lab}: {frag_lab}")
        if sink == "iceberg":
            ax1.plot(t, ts["snapshots"], "--", color=c, alpha=0.6,
                     label=f"{lab}: snapshots")
        # density over time, both stores. NOTE this run uses the sinks' operational
        # default codec (zstd), so it is an internally-consistent zstd-vs-zstd view of
        # THIS run only -- the codec-controlled cross-store density verdict is the lz4
        # footprint/scale figures. The contrast here is the shape of each curve: Doris
        # flat (continuous internal compaction) vs Iceberg drift-then-maintenance-repay.
        ok = ts["rows"] > 0
        ax2.plot(t[ok], ts["bytes"][ok] / ts["rows"][ok], "-", color=c, label=lab)
        age = ts["vis_age_s"].where(ts["vis_age_s"] >= 0)
        ax3.plot(t, age, "-", color=c, label=lab)
    ax1.set_ylabel("Count"); ax1.set_title("Fragment accumulation")
    ax2.set_ylabel("On-disk bytes/row")
    ax2.set_title("Storage density over time (zstd, this run)")
    ax3.set_ylabel("Visibility age of newest data (s)")
    ax3.set_title("Freshness drift")
    for ax in (ax1, ax2, ax3):
        ax.set_xlabel("Elapsed (min)"); ax.grid(alpha=0.3); ax.legend(fontsize=7)

    # maintenance repayment annotation (iceberg fp before/after the rewrite+expire)
    d = sorted(_glob.glob(str(ROOT / "results" / "platform" / "rawlong_iceberg_spark_*")))
    if d:
        try:
            fb = pd.read_csv(Path(d[-1]) / "fp_before.csv").iloc[0]
            fa = pd.read_csv(Path(d[-1]) / "fp_after.csv").iloc[0]
            ax2.set_title(f"Storage density over time (zstd, this run)\n"
                          f"(Iceberg maintenance: "
                          f"{fb['bytes_per_row']:.1f} -> {fa['bytes_per_row']:.1f} B/row)",
                          fontsize=9)
        except Exception:
            pass
    _save(fig, "eval_platform_longevity")


# ── raw-vs-aggregated head-to-head table ─────────────────────────────────────────
def headtohead(df):
    """Regenerate results/platform_tables/raw_vs_aggregated_headtohead.csv from
    platform_results. Spark legs only (the doris/flink raw connector commits 0 rows),
    zstd, and the footprint rows come from the identical shared-dataset fresh tables
    (shared_fp_* / rawstatic_fp_*), not the ever-growing streaming sinks."""
    def winner(doris, ice, higher_better=False):
        if doris != doris or ice != ice:
            return "NA"
        hi, lo = max(doris, ice), min(doris, ice)
        if hi == 0 or (hi - lo) / hi < 0.05:
            return "tie"
        best = max if higher_better else min
        return "doris" if best(doris, ice) == doris else "iceberg"

    spark = df[df["engine"] == "spark"]
    rows = []

    def emit(axis, metric, dataset, sub, col, higher_better=False):
        m = sub.groupby("sink")[col].mean()
        d, i = m.get("doris", float("nan")), m.get("iceberg", float("nan"))
        if d == d or i == i:
            rows.append({"axis": axis, "metric": metric, "dataset": dataset,
                         "doris": round(d, 1), "iceberg": round(i, 1),
                         "winner": winner(d, i, higher_better)})

    for ds in ("aggregated", "raw"):
        sub = spark[spark["dataset"] == ds]
        emit("throughput", "write_rps_spark_100k", ds,
             sub[sub["rate_rps"] == 100000], "write_rps", higher_better=True)
        emit("freshness", "p50_ms_spark", ds,
             sub[sub["freshness_p50_ms"].notna()], "freshness_p50_ms")
        # pin queries to the identical medium-scale shared datasets (the rawscale_* runs
        # are the separate scale-validity axis and must not pool into this table)
        q_prefix = "shared_query" if ds == "aggregated" else "rawstatic_query"
        for q in ("Q1", "Q2", "Q3"):
            emit("query", f"{q}_mean_ms", ds,
                 sub[(sub["query_id"] == q) & sub["run_id"].str.startswith(q_prefix)],
                 "query_mean_ms")
        # footprint comparisons are lz4-only (2026-07-03 decision): both stores at an
        # explicitly fixed lz4 codec (doris's FE default is zstd, so lz4 is explicit
        # on both sides)
        fp_prefix = "shared_fp" if ds == "aggregated" else "rawlz4dense_fp"
        emit("footprint", "bytes_per_row", ds,
             sub[sub["run_id"].str.startswith(fp_prefix) & (sub["codec"] == "lz4")],
             "bytes_per_row")
        emit("schema", "change_ms", ds,
             sub[sub["schema_change_ms"].notna()], "schema_change_ms")

    out = pd.DataFrame(rows)
    out.to_csv(CSV_DIR / "raw_vs_aggregated_headtohead.csv", index=False)
    print(f"Saved raw_vs_aggregated_headtohead.csv ({len(out)} rows)")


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
                     "schema_mode", "slice", "dataset", "query_id", "commit_hash",
                     "notes", "ts"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
    if "dataset" not in df.columns:
        df["dataset"] = "aggregated"
    df["dataset"] = df["dataset"].fillna(
        df["run_id"].str.startswith("raw").map({True: "raw", False: "aggregated"}))
    # The report compares the stores through the Spark legs only (2026-07-03 decision:
    # Flink is excluded from all visualizations and thesis text; its runs stay in
    # platform_results untouched).
    df = df[df["engine"] == "spark"]
    print(f"Loaded {len(df)} spark-leg platform_results rows "
          f"(sinks={sorted(df.sink.dropna().unique())}, "
          f"datasets={sorted(df.dataset.dropna().unique())}).")

    agg = df[df["dataset"] != "raw"]
    raw = df[df["dataset"] == "raw"]
    fig_throughput(agg)
    fig_freshness(agg)
    fig_query(agg)
    # footprint comparisons are lz4-only (both stores at an explicitly fixed codec)
    fig_footprint(agg[agg["codec"] == "lz4"])
    fig_recovery(agg)
    if not raw.empty:
        fig_throughput(raw, suffix="_raw")
        # doris/flink raw: the connector commits ~0 rows (known limitation), so its few
        # freshness samples (from the one partially-committing 3k rep) are artifacts --
        # near-zero bars would read as "freshest" -- keep the cell only in the throughput
        # figure, which is what actually shows the collapse.
        fig_freshness(raw[~((raw["sink"] == "doris") & (raw["engine"] == "flink"))],
                      suffix="_raw")
        # raw query rows come from three sessions on different tables (rawstatic 879k,
        # rawscale 3.9M, rawuw 879k+ingest): never pool them. The static figure keeps
        # the identical-879k dataset; the uw figure is the self-consistent cold+uw pair
        # measured in one session; rawscale feeds fig_scale only.
        fig_query(raw[raw["run_id"].str.startswith("rawstatic_")], suffix="_raw")
        fig_query(raw[raw["run_id"].str.startswith("rawuw_")], suffix="_raw_uw")
        # lz4-only, dense dataset only: the headline identical-dataset comparison
        # (the comp/scale lz4 datasets appear per-dataset in fig_scale; pooling the
        # three into one mean would mix compositions)
        fig_footprint(raw[raw["run_id"].str.startswith("rawlz4dense")], suffix="_raw")
        # Axis 4a raw re-scope (2026-07-12): stateless raw sink + fault injection,
        # with freshness-spike / commit-stall / delivery-correctness columns
        fig_recovery(raw, suffix="_raw")
        fig_scale(raw)
        fig_schema(raw)   # Axis 4b now on the raw 2x2 (rawlz4*_schema_*)
    fig_longevity()
    headtohead(df)
    print(f"Figures -> {FIG_DIR}\nTables -> {CSV_DIR}")


if __name__ == "__main__":
    main()
