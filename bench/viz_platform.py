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


SUFFIX = ""   # set from --out-suffix; e.g. "_bd" so bd figures never overwrite stackie ones
EXPECTED_REPS = 3   # the protocol's n; cells below this are reported, not hidden


def _warn_thin_cells(g, what, n_col="count"):
    """Print any aggregated cell whose repetition count is below the protocol's n.

    The contaminated bd Axis-1 run was averaged from cells where some reps had collapsed;
    with the harness validity gate those reps are now excluded, so a cell can legitimately
    end up with n<3. That must be visible when reading the figure rather than silently
    folded into a mean."""
    if n_col not in g.columns:
        return
    thin = g[g[n_col] < EXPECTED_REPS]
    if thin.empty:
        return
    print(f"[viz] WARNING {what}: {len(thin)} cell(s) below n={EXPECTED_REPS}:")
    for _, r in thin.iterrows():
        dims = ", ".join(f"{c}={r[c]}" for c in g.columns if c not in (n_col, "mean", "std"))
        print(f"[viz]   n={int(r[n_col])}  {dims}")

def _save(fig, name):
    plt.tight_layout()
    fig.savefig(FIG_DIR / f"{name}{SUFFIX}.pdf")
    fig.savefig(FIG_DIR / f"{name}{SUFFIX}.png", dpi=110)
    plt.close(fig)
    print(f"Saved {name}{SUFFIX}.pdf")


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

# streaming axes over the same 2x2 grid (run_raw_grid_stream.sh -> rawgrid<ds>_*). The
# smoke variant is rawsmokegrid* and is excluded by the startswith("rawgrid") filters.
GRID_SETS = [("rawgriddense1m",   "dense\n1M"),
             ("rawgridsparse1m",  "sparse\n1M"),
             ("rawgriddense10m",  "dense\n10M"),
             ("rawgridsparse10m", "sparse\n10M")]


def _scale_pts(df):
    """Shared extraction for the footprint-density and query-scale figures: per grid dataset
    (SCALE_SETS), the max rows, mean B/row, and mean cold-query latency per sink. Returns
    None if the lz4 footprint runs don't exist yet."""
    d = df[df["engine"] == "spark"].copy()
    pts = {}
    for fp_pref, q_pref, _ in SCALE_SETS:
        fp = d[d["run_id"].str.startswith(f"{fp_pref}_fp") & d["bytes_per_row"].notna()]
        q = (d[d["run_id"].str.startswith(f"{q_pref}_query") & d["query_mean_ms"].notna()]
             if q_pref else d.iloc[0:0])
        if fp.empty:
            return None
        pts[fp_pref] = {
            "rows": fp.groupby("sink")["rows_ingested"].max(),
            "bpr": fp.groupby("sink")["bytes_per_row"].mean(),
            "qms": q.groupby("sink")["query_mean_ms"].mean(),   # mean over Q1-Q3
        }
    return pts


def fig_footprint_density(df):
    """Per-cell on-disk density (B/row, lz4) across the size x cadence grid: the composition
    story (Doris leaner on the lower-entropy sparse vehicles; winner never flips with size)."""
    pts = _scale_pts(df)
    if pts is None:
        print("[viz] no lz4 grid footprint rows; skip fig_footprint_density"); return
    recs = [{"dataset": pref, "sink": sink, "rows": int(pts[pref]["rows"].get(sink, 0)),
             "bytes_per_row": round(pts[pref]["bpr"][sink], 1)}
            for pref, _, _ in SCALE_SETS for sink in pts[pref]["bpr"].index]
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_footprint_density.csv", index=False)

    fig, ax = plt.subplots(figsize=(6.5, 3.8))
    x = np.arange(len(SCALE_SETS)); w = 0.35
    for i, sink in enumerate(("doris", "iceberg")):
        vals = [pts[pref]["bpr"].get(sink, np.nan) for pref, _, _ in SCALE_SETS]
        ax.bar(x + (i - 0.5) * w, vals, w, color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, vals):
            if v == v:
                ax.text(xi, v, f"{v:.1f}", ha="center", va="bottom", fontsize=8)
    ax.set_xticks(x); ax.set_xticklabels([lab for _, _, lab in SCALE_SETS], fontsize=8)
    ax.set_ylabel("On-disk bytes/row (lz4)")
    ax.set_title("Footprint density per raw dataset (lz4)")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_footprint_density")


def fig_query_scale(df):
    """Cold query latency (mean Q1-Q3) vs table size (log-log), aggregated over composition
    per (sink, size): the query verdict is robust to scale, and the Doris gap narrows because
    only its windowed Q3 grows while Iceberg's fixed Spark SQL overhead does not."""
    pts = _scale_pts(df)
    if pts is None:
        print("[viz] no lz4 grid query rows; skip fig_query_scale"); return
    SIZE_GROUPS = [("rawlz4dense1m", "rawlz4sparse1m"),
                   ("rawlz4dense10m", "rawlz4sparse10m")]
    fig, ax = plt.subplots(figsize=(6, 3.8))
    recs = []
    for sink in ("doris", "iceberg"):
        xs, qms = [], []
        for prefs in SIZE_GROUPS:
            rws = [int(pts[p]["rows"].get(sink, 0)) for p in prefs]
            qs = [pts[p]["qms"].get(sink, np.nan) for p in prefs]
            if 0 in rws or any(q != q for q in qs):
                continue
            xs.append(float(np.mean(rws))); qms.append(float(np.mean(qs)))
        for xv, qv in zip(xs, qms):
            recs.append({"sink": sink, "rows": int(xv), "query_mean_ms": round(qv, 1)})
        if len(xs) >= 2:
            ax.plot(xs, qms, "o-", color=SINK_COLORS[sink], label=LABEL[sink])
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_query_scale.csv", index=False)
    ax.set_xscale("log"); ax.set_yscale("log")
    ax.set_xlabel("Raw table size (rows)")
    ax.set_ylabel("Cold query latency (ms, mean Q1-Q3)")
    ax.set_title("Query latency vs table size")
    ax.grid(alpha=0.3, which="both"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_query_scale")


def fig_query_grid(df):
    """Per-query (Q1/Q2/Q3) cold latency vs table size across the grid, one panel per query,
    aggregated over composition per size. Shows the per-query detail the medium headline used
    to carry: Q1/Q2 stay cheap, only Doris's windowed Q3 grows with the table while Iceberg's
    fixed Spark SQL overhead is flat throughout. Reads rawlz4<ds>_query rows."""
    d = df[df["engine"] == "spark"].copy()
    pts = _scale_pts(df)                     # rows per dataset come from the footprint rows
    if pts is None:
        print("[viz] no lz4 grid rows; skip fig_query_grid"); return
    SIZE_GROUPS = [("rawlz4dense1m", "rawlz4sparse1m"),
                   ("rawlz4dense10m", "rawlz4sparse10m")]
    qids = ["Q1", "Q2", "Q3"]
    def qlat(pref, qid, sink):               # per-query mean latency from the query rows
        sub = d[d["run_id"].str.startswith(f"{pref}_query") & (d["query_id"] == qid)
                & d["query_mean_ms"].notna()]
        m = sub.groupby("sink")["query_mean_ms"].mean()
        return float(m[sink]) if sink in m.index else np.nan
    recs = []
    # Sized close to the thesis \linewidth (7.2in vs ~6.3in) so LaTeX barely downscales
    # it: a wider figure shrinks the fonts and flattens the panels on the page.
    QTITLE = {"Q1": "Q1: point lookup", "Q2": "Q2: range scan", "Q3": "Q3: windowed LAG"}
    fig, axes = plt.subplots(1, 3, figsize=(7.2, 4.2), sharey=True)
    any_data = False
    for ax, qid in zip(axes, qids):
        for sink in ("doris", "iceberg"):
            xs, ys = [], []
            for prefs in SIZE_GROUPS:
                rws = [float(pts[p]["rows"].get(sink, np.nan)) for p in prefs]
                lats = [qlat(p, qid, sink) for p in prefs]
                if all(r == r for r in rws) and all(v == v for v in lats):
                    xs.append(float(np.mean(rws))); ys.append(float(np.mean(lats)))
            for xv, yv in zip(xs, ys):
                recs.append({"query": qid, "sink": sink, "rows": int(xv),
                             "query_mean_ms": round(yv, 1)})
            if len(xs) >= 2:
                ax.plot(xs, ys, "o-", color=SINK_COLORS[sink], label=LABEL[sink],
                        linewidth=2.0, markersize=7); any_data = True
        ax.set_xscale("log"); ax.set_yscale("log")
        ax.set_title(QTITLE.get(qid, qid), fontsize=12)
        ax.set_xlabel("Table size (rows)", fontsize=11)
        ax.tick_params(labelsize=10)
        ax.grid(alpha=0.3, which="both")
    if not any_data:
        plt.close(fig); print("[viz] no grid per-query rows; skip fig_query_grid"); return
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_query_grid.csv", index=False)
    axes[0].set_ylabel("Cold query latency (ms, log)", fontsize=11)
    # Headroom so the legend cannot sit on top of the cheapest series (Doris Q1).
    axes[0].set_ylim(top=axes[0].get_ylim()[1] * 3)
    axes[0].legend(fontsize=9, loc="upper left", framealpha=0.9)
    # The query descriptions now live in the panel titles; the caption carries the rest,
    # so a suptitle would only duplicate it and steal vertical space.
    _save(fig, "eval_platform_query_grid")

    # The thesis prints these one query per figure rather than as a three-panel strip: at
    # \linewidth the strip's panels come out ~1.3in tall and unreadable. Each single is
    # sized to the width it is included at (0.72\linewidth), so LaTeX barely rescales it.
    # A common y-range is forced across the three so they stay comparable to each other.
    qdf = pd.DataFrame(recs)
    ylim = (0.6 * qdf["query_mean_ms"].min(), 2.0 * qdf["query_mean_ms"].max())
    for qid in qids:
        sub = qdf[qdf["query"] == qid]
        if sub.empty:
            continue
        f1, a1 = plt.subplots(figsize=(4.6, 3.2))
        for sink in ("doris", "iceberg"):
            ser = sub[sub["sink"] == sink].sort_values("rows")
            if len(ser) < 2:
                continue
            a1.plot(ser["rows"], ser["query_mean_ms"], "o-", color=SINK_COLORS[sink],
                    label=LABEL[sink], linewidth=2.0, markersize=7)
        a1.set_xscale("log"); a1.set_yscale("log"); a1.set_ylim(*ylim)
        a1.set_xlabel("Table size (rows)", fontsize=10)
        a1.set_ylabel("Cold query latency (ms, log)", fontsize=10)
        a1.tick_params(labelsize=9)
        a1.grid(alpha=0.3, which="both")
        a1.legend(fontsize=8.5, loc="upper left", framealpha=0.9)
        _save(f1, f"eval_platform_query_{qid.lower()}")


# ── footprint scalability: total on-disk size vs table size across the grid ───────
COMP_COLOR = {"dense": "#d62728", "sparse": "#9467bd"}


def fig_footprint_scale(df):
    """Footprint SCALABILITY across the size x cadence grid: does the storage gap hold as the
    table grows 1M -> 10M? Left: total on-disk size (MiB, log) vs rows (log) for
    {doris,iceberg} x {dense,sparse}; both slopes ~1 (linear scaling), Iceberg above Doris at
    both sizes. Right: the Iceberg/Doris footprint ratio vs size, which stays ~1.7x (the
    lakehouse never catches up). Reads the lz4 grid footprint rows (rawlz4<ds>_fp)."""
    d = df[df["engine"] == "spark"].copy()
    pts = {}
    for fp_pref, _q, _lab in SCALE_SETS:
        fp = d[d["run_id"].str.startswith(f"{fp_pref}_fp") & d["footprint_gib"].notna()]
        if fp.empty:
            print(f"[viz] no {fp_pref} footprint rows; skip fig_footprint_scale"); return
        pts[fp_pref] = {"comp": "dense" if "dense" in fp_pref else "sparse",
                        "rows": fp.groupby("sink")["rows_ingested"].max(),
                        "gib": fp.groupby("sink")["footprint_gib"].mean()}
    # series keyed by (sink, composition); ratio keyed by (composition, rows)
    series, wide = {}, {}
    for p in pts.values():
        for sink in p["gib"].index:
            r = float(p["rows"].get(sink, np.nan)); g = float(p["gib"][sink])
            series.setdefault((sink, p["comp"]), []).append((r, g))
            wide.setdefault((p["comp"], round(r)), {})[sink] = g
    recs = []
    for (comp, rows_v), g in sorted(wide.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        if {"doris", "iceberg"} <= set(g):
            recs.append({"composition": comp, "rows": rows_v,
                         "doris_mib": round(g["doris"] * 1024, 2),
                         "iceberg_mib": round(g["iceberg"] * 1024, 2),
                         "ratio_ice_over_doris": round(g["iceberg"] / g["doris"], 3)})
    pd.DataFrame(recs).to_csv(CSV_DIR / "platform_footprint_scale.csv", index=False)

    fig, (axL, axR) = plt.subplots(1, 2, figsize=(9.5, 3.8))
    for (sink, comp), vals in sorted(series.items()):
        vals = sorted(vals)
        axL.plot([v[0] for v in vals], [v[1] * 1024 for v in vals], marker="o",
                 color=SINK_COLORS[sink], linestyle="-" if comp == "dense" else "--",
                 label=f"{LABEL[sink].split()[0]} / {comp}")
    axL.set_xscale("log"); axL.set_yscale("log")
    axL.set_xlabel("Table size (rows)"); axL.set_ylabel("On-disk size (MiB, lz4)")
    axL.set_title("Footprint vs table size (both scale linearly)")
    axL.grid(alpha=0.3, which="both"); axL.legend(fontsize=7)
    for comp in ("dense", "sparse"):
        sub = sorted([r for r in recs if r["composition"] == comp], key=lambda r: r["rows"])
        if len(sub) >= 2:
            axR.plot([r["rows"] for r in sub], [r["ratio_ice_over_doris"] for r in sub],
                     marker="s", color=COMP_COLOR[comp],
                     linestyle="-" if comp == "dense" else "--", label=comp)
    axR.axhline(1.0, color="#bbb", lw=0.8, ls=":")           # parity reference
    axR.set_xscale("log"); axR.set_ylim(0, 2.2)
    axR.set_xlabel("Table size (rows)")
    axR.set_ylabel("Footprint ratio (Iceberg / Doris)")
    axR.set_title("Density gap vs table size (scale-stable)")
    axR.grid(alpha=0.3, which="both"); axR.legend(fontsize=8, title="composition")
    _save(fig, "eval_platform_footprint_scale")


# ── streaming grid: Axis-1 throughput per dataset (20K + 100K) ────────────────────
def fig_grid_throughput(df):
    """Sustained commit rate per grid dataset at 20K and 100K: the throughput tie across
    size/composition, with the mild key-skew dip at the 100K ceiling. rawgrid<ds>_ ingest."""
    d = df[df["run_id"].str.startswith("rawgrid") & df["write_rps"].notna()
           & df["rate_rps"].notna()].copy()
    if d.empty:
        print("[viz] no grid throughput rows; skip fig_grid_throughput"); return
    d["dskey"] = "rawgrid" + d["slice"].astype(str)
    label = {p: l for p, l in GRID_SETS}
    present = [p for p, _ in GRID_SETS if p in set(d["dskey"])]
    if not present:
        print("[viz] no recognised grid ds; skip fig_grid_throughput"); return
    rates = sorted(d["rate_rps"].dropna().unique())
    tg = (d.groupby(["dskey", "sink", "rate_rps"])["write_rps"]
          .agg(["mean", "std", "count"]).reset_index())
    tg.to_csv(CSV_DIR / "platform_grid_throughput.csv", index=False)
    # Surface the repetition count: a cell that could not produce the full n (reps
    # discarded by the harness validity gate) must be visible, not silently averaged.
    _warn_thin_cells(tg, "grid throughput")
    xlab = [label[p] for p in present]; x = np.arange(len(present))
    fig, ax = plt.subplots(figsize=(7, 4))
    combos = [(s, r) for s in ("doris", "iceberg") for r in rates]
    w = 0.8 / max(len(combos), 1)
    for j, (sink, rate) in enumerate(combos):
        vals, errs = [], []
        for p in present:
            row = tg[(tg.dskey == p) & (tg.sink == sink) & (tg.rate_rps == rate)]
            vals.append(row["mean"].iloc[0] if not row.empty else np.nan)
            errs.append(row["std"].iloc[0] if not row.empty else 0)
        off = (j - (len(combos) - 1) / 2) * w
        ax.bar(x + off, vals, w, yerr=np.nan_to_num(errs), capsize=2,
               color=SINK_COLORS[sink], alpha=1.0 if rate == min(rates) else 0.5,
               label=f"{LABEL[sink]} @{int(rate/1000)}k")
    ax.set_xticks(x); ax.set_xticklabels(xlab, fontsize=8)
    ax.set_ylabel("Sustained commit rate (rows/s)")
    ax.set_title("Axis 1: throughput per grid dataset")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=7)
    _save(fig, "eval_platform_grid_throughput")


# ── streaming grid: Axis-1 freshness per dataset at the 20K sustained rate ─────────
def fig_grid_freshness(df):
    """Freshness p50 (p95 whisker) per grid dataset at the 20K sustained rate. rawgrid<ds>_."""
    d = df[df["run_id"].str.startswith("rawgrid") & (df["rate_rps"] == 20000)
           & df["freshness_p50_ms"].notna()].copy()
    if d.empty:
        print("[viz] no grid freshness @20k rows; skip fig_grid_freshness"); return
    d["dskey"] = "rawgrid" + d["slice"].astype(str)
    label = {p: l for p, l in GRID_SETS}
    present = [p for p, _ in GRID_SETS if p in set(d["dskey"])]
    fg = (d.groupby(["dskey", "sink"])[["freshness_p50_ms", "freshness_p95_ms"]]
          .mean().reset_index())
    fg.to_csv(CSV_DIR / "platform_grid_freshness_20k.csv", index=False)
    xlab = [label[p] for p in present]; x = np.arange(len(present)); w2 = 0.35
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, sink in enumerate(("doris", "iceberg")):
        p50, p95 = [], []
        for p in present:
            row = fg[(fg.dskey == p) & (fg.sink == sink)]
            p50.append(row["freshness_p50_ms"].iloc[0] if not row.empty else np.nan)
            p95.append(row["freshness_p95_ms"].iloc[0] if not row.empty else np.nan)
        p50 = np.array(p50, float); p95 = np.array(p95, float)
        ax.bar(x + (i - 0.5) * w2, p50, w2, yerr=np.clip(p95 - p50, 0, None), capsize=3,
               color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w2, p50):
            if v == v:
                ax.text(xi, v, f"{v/1000:.1f}", ha="center", va="bottom", fontsize=7)
    ax.set_xticks(x); ax.set_xticklabels(xlab, fontsize=8)
    ax.set_ylabel("Freshness p50 ms (whisker=p95)")
    ax.set_title("Axis 1: freshness at the 20K sustained rate")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_grid_freshness")


def fig_grid_freshness_100k(df):
    """Freshness p50 (p95 whisker) per grid dataset at the 100K ceiling rate. Under saturation
    the commit backlog grows, so the freshness gap widens sharply and the dense-1M feed's
    9-vehicle key skew gives Iceberg an outsized tail. rawgrid<ds>_ ingest rows @100K."""
    d = df[df["run_id"].str.startswith("rawgrid") & (df["rate_rps"] == 100000)
           & df["freshness_p50_ms"].notna()].copy()
    if d.empty:
        print("[viz] no grid freshness @100k rows; skip fig_grid_freshness_100k"); return
    d["dskey"] = "rawgrid" + d["slice"].astype(str)
    label = {p: l for p, l in GRID_SETS}
    present = [p for p, _ in GRID_SETS if p in set(d["dskey"])]
    g = (d.groupby(["dskey", "sink"])[["freshness_p50_ms", "freshness_p95_ms"]]
         .mean().reset_index())
    g.to_csv(CSV_DIR / "platform_grid_freshness_100k.csv", index=False)
    xlab = [label[p] for p in present]; x = np.arange(len(present)); w = 0.35
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, sink in enumerate(("doris", "iceberg")):
        p50, p95 = [], []
        for p in present:
            row = g[(g.dskey == p) & (g.sink == sink)]
            p50.append(row["freshness_p50_ms"].iloc[0] if not row.empty else np.nan)
            p95.append(row["freshness_p95_ms"].iloc[0] if not row.empty else np.nan)
        p50 = np.array(p50, float); p95 = np.array(p95, float)
        ax.bar(x + (i - 0.5) * w, p50, w, yerr=np.clip(p95 - p50, 0, None), capsize=3,
               color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, p50):
            if v == v:
                ax.text(xi, v, f"{v/1000:.1f}", ha="center", va="bottom", fontsize=7)
    ax.set_xticks(x); ax.set_xticklabels(xlab, fontsize=8)
    ax.set_ylabel("Freshness p50 ms (whisker=p95)")
    ax.set_title("Axis 1: freshness at the 100K ceiling rate")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_grid_freshness_100k")


# ── streaming grid: A3 read-under-write penalty across the 2x2 ────────────────────
def fig_grid_uw(df):
    """Under-write penalty (mean Q1-Q3 query_delta_uw_ms) per grid dataset. Each cell's
    delta is uw - its OWN in-session cold pass (rawgrid<ds>_uw_ rows)."""
    d = df[df["run_id"].str.startswith("rawgrid") & df["run_id"].str.contains("_uw_")
           & df["query_delta_uw_ms"].notna()].copy()
    if d.empty:
        print("[viz] no grid under-write rows; skip fig_grid_uw"); return
    d["dskey"] = "rawgrid" + d["slice"].astype(str)
    label = {p: l for p, l in GRID_SETS}
    present = [p for p, _ in GRID_SETS if p in set(d["dskey"])]
    g = d.groupby(["dskey", "sink"])["query_delta_uw_ms"].mean().reset_index()
    g.to_csv(CSV_DIR / "platform_grid_uw.csv", index=False)
    xlab = [label[p] for p in present]; x = np.arange(len(present)); w = 0.35
    fig, ax = plt.subplots(figsize=(8, 4))
    negative = (g["query_delta_uw_ms"] < 0).any()
    for i, sink in enumerate(("doris", "iceberg")):
        vals = [g[(g.dskey == p) & (g.sink == sink)]["query_delta_uw_ms"].mean()
                for p in present]
        ax.bar(x + (i - 0.5) * w, vals, w, color=SINK_COLORS[sink], label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, vals):
            if v == v:
                ax.text(xi, v, f"{v:.0f}", ha="center",
                        va="bottom" if v >= 0 else "top", fontsize=8)
    if negative:
        ax.set_yscale("symlog", linthresh=10); ax.axhline(0, color="#888", lw=0.6)
    ax.set_xticks(x); ax.set_xticklabels(xlab, fontsize=8)
    ax.set_ylabel("Under-write penalty (ms, uw - cold)")
    ax.set_title("A3: read-under-write penalty per grid dataset")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_grid_uw")


# ── resilience (Axis 4a) on the grid 1M pair (composition under fault) ────────────
def fig_grid_recovery(df):
    """Recovery time per fault on the grid 1M pair (dense-1M vs sparse-1M). The sole
    resilience figure in the grid-only report; recovery is rate x fault-window bounded, so
    the pair shows the composition/partition-skew contrast. rawgrid{dense1m,sparse1m}_ faults.
    netem is EXCLUDED: its injected delay hits Doris's BE nodes (stackie2/3) but not Iceberg's
    RustFS (stackie1), a topology artifact rather than a store comparison. Kills only."""
    d = df[df["run_id"].str.startswith("rawgrid") & df["fault"].notna()
           & (df["fault"] != "netem")].copy()
    if d.empty:
        print("[viz] no grid fault rows; skip fig_grid_recovery"); return
    d["dskey"] = "rawgrid" + d["slice"].astype(str)
    label = {p: l.replace("\n", "-") for p, l in GRID_SETS}
    present = [p for p, _ in GRID_SETS if p in set(d["dskey"])]
    g = d.groupby(["dskey", "sink", "fault"])["recovery_s"].mean().reset_index()
    g.to_csv(CSV_DIR / "platform_grid_recovery.csv", index=False)
    faults = sorted(d["fault"].dropna().unique())
    cells = [(p, flt) for p in present for flt in faults]
    xlab = [f"{label[p]}\n{flt}" for p, flt in cells]; x = np.arange(len(cells)); w = 0.38
    fig, ax = plt.subplots(figsize=(9.5, 4))
    for i, sink in enumerate(("doris", "iceberg")):
        vals = []
        for p, flt in cells:
            row = g[(g.dskey == p) & (g.sink == sink) & (g.fault == flt)]
            vals.append(row["recovery_s"].iloc[0] if not row.empty else np.nan)
        ax.bar(x + (i - 0.5) * w, np.nan_to_num(vals), w, color=SINK_COLORS[sink],
               label=LABEL[sink])
        for xi, v in zip(x + (i - 0.5) * w, vals):
            if v != v:
                ax.text(xi, 0.02, "no rec.\nin window", ha="center", va="bottom",
                        fontsize=6, rotation=90, color="#900")
    ax.set_xticks(x); ax.set_xticklabels(xlab, fontsize=7)
    ax.set_ylabel("Recovery time (s)")
    ax.set_title("Axis 4a: fault recovery on the grid 1M pair")
    ax.grid(alpha=0.3, axis="y"); ax.legend(fontsize=8)
    _save(fig, "eval_platform_grid_recovery")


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
    ax2.set_title("Storage density over time (operational default)")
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
            ax2.set_title(f"Storage density over time (operational default)\n"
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
    ap.add_argument("--out-suffix", default="", help="append to every figure name, e.g. _bd (keeps stackie figs)")
    args = ap.parse_args()
    global SUFFIX; SUFFIX = args.out_suffix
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
        # GRID-ONLY report (2026-07-18): the medium-slice headline figures were dropped; every
        # dataset-sensitive axis reports on the size x cadence grid, where each cell is still
        # identical rows in both stores. Axis 2 (query): mean-vs-size + per-query breakdown.
        fig_query_scale(raw)         # cold query latency (mean Q1-Q3) vs table size
        fig_query_grid(raw)          # per-query Q1/Q2/Q3 latency vs size (breakdown)
        # Axis 3 (footprint): per-cell density bars + growth/ratio scalability.
        fig_footprint_density(raw)
        fig_footprint_scale(raw)
        fig_schema(raw)   # Axis 4b on the raw 2x2 (rawlz4*_schema_*)
        # Axis 1 streaming (throughput + freshness) + A3 under-write on the grid.
        fig_grid_throughput(raw)       # throughput per dataset (20K + 100K)
        fig_grid_freshness(raw)        # freshness p50 at the 20K sustained rate
        fig_grid_freshness_100k(raw)   # freshness at the 100K ceiling (gap widens under load)
        fig_grid_uw(raw)
        # Axis 4a resilience on the grid 1M pair (rawgrid dense1m/sparse1m fault rows).
        fig_grid_recovery(raw)
    fig_longevity()
    headtohead(df)
    print(f"Figures -> {FIG_DIR}\nTables -> {CSV_DIR}")


if __name__ == "__main__":
    main()
