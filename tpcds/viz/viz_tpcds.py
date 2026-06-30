#!/usr/bin/env python3
"""
TPC-DS figures from ufms.tpcds_results — Doris (warehouse) vs Spark/Iceberg (lakehouse).

Aggregates per (engine, sf, query) mean elapsed over OK reps (same pattern as
viz_platform.py) and writes PDF+PNG into thesis_report/graphics/OLAP/ (the existing
fig_olap_* family; new figures are prefixed eval_tpcds_ so they don't clobber the
SF=100 study figures):

  eval_tpcds_suite_total.pdf   suite total query time per engine per SF (log)
  eval_tpcds_scatter.pdf       per-query Doris vs Iceberg latency (log-log; diagonal = parity)
  eval_tpcds_speedup.pdf       per-query Iceberg/Doris slowdown distribution
  eval_tpcds_success.pdf       OK / FAIL query counts per engine per SF

  uv run python tpcds/viz/viz_tpcds.py [--run-prefix <p>]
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

sys.path.insert(0, str(Path(__file__).parent.parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS, DORIS_DB

ROOT = Path(__file__).resolve().parent.parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "OLAP"
CSV_DIR = ROOT / "tpcds" / "results" / "tables"
FIG_DIR.mkdir(parents=True, exist_ok=True)
CSV_DIR.mkdir(parents=True, exist_ok=True)

ENG_COLOR = {"doris": "#E25822", "spark_iceberg": "#2ca02c", "clickhouse": "#1f77b4"}
ENG_LABEL = {"doris": "Doris (two-tier)", "spark_iceberg": "Iceberg/Spark (lakehouse)",
             "clickhouse": "ClickHouse"}

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10, "legend.fontsize": 9,
    "xtick.labelsize": 9, "ytick.labelsize": 9, "figure.dpi": 120, "savefig.dpi": 150,
    "savefig.bbox": "tight", "pdf.fonttype": 42,
})


def fetch_df(run_prefix=""):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=DORIS_DB)
    where = "WHERE run_id LIKE %(p)s" if run_prefix else ""
    df = pd.read_sql(f"SELECT * FROM tpcds_results {where}", conn,
                     params={"p": f"{run_prefix}%"} if run_prefix else {})
    conn.close()
    return df


def _save(fig, name):
    plt.tight_layout()
    fig.savefig(FIG_DIR / f"{name}.pdf"); fig.savefig(FIG_DIR / f"{name}.png", dpi=110)
    plt.close(fig); print(f"Saved {name}.pdf")


def agg_ok(df):
    """Mean elapsed_ms over OK reps, per (engine, sf, query_id)."""
    ok = df[df["status"] == "OK"].copy()
    ok["elapsed_ms"] = pd.to_numeric(ok["elapsed_ms"], errors="coerce")
    return (ok.groupby(["engine", "sf", "query_id"])["elapsed_ms"]
            .mean().reset_index())


# Chapter-8 (serving-storage) house style: engine on x, the secondary dimension as
# solid vs hatched bars with a white legend box, value labels above every bar, black
# bar edges, log y where the range is wide. fig_olap_* use codec (LZ4/ZSTD); here the
# secondary dimension is scale factor (SF1 solid / SF10 hatched).
CH8_COLOR = {"doris": "#2E9BD6", "spark_iceberg": "#E25822", "clickhouse": "#F2C744"}
SF_HATCH = {1: "", 10: "//", 20: "xx", 100: ".."}


def fig_suite_total(df):
    g = agg_ok(df)
    if g.empty:
        print("[viz] no OK rows; skip suite_total"); return
    tot = g.groupby(["engine", "sf"])["elapsed_ms"].sum().reset_index()
    tot["total_s"] = tot["elapsed_ms"] / 1000.0
    tot.to_csv(CSV_DIR / "tpcds_suite_total.csv", index=False)
    engs = [e for e in ("spark_iceberg", "doris", "clickhouse") if e in set(tot["engine"])]
    sfs = sorted(int(s) for s in tot["sf"].unique())
    x = np.arange(len(engs)); w = 0.8 / max(len(sfs), 1)
    fig, ax = plt.subplots(figsize=(7, 4))
    for j, sf in enumerate(sfs):
        for i, e in enumerate(engs):
            row = tot[(tot["engine"] == e) & (tot["sf"] == sf)]
            if row.empty:
                continue
            val = float(row["total_s"].iloc[0])
            xi = x[i] + (j - (len(sfs) - 1) / 2) * w
            ax.bar(xi, val, w, color=CH8_COLOR.get(e, "#888"), edgecolor="black",
                   linewidth=0.8, hatch=SF_HATCH.get(sf, ""))
            ax.text(xi, val, f"{val:.0f}s", ha="center", va="bottom", fontsize=8)
    # legend: scale factor as solid/hatched white swatches (codec-style in fig_olap_*)
    from matplotlib.patches import Patch
    handles = [Patch(facecolor="white", edgecolor="black", hatch=SF_HATCH.get(sf, ""),
                     label=f"SF{sf}") for sf in sfs]
    ax.legend(handles=handles, title="scale factor", loc="upper right")
    ax.set_xticks(x); ax.set_xticklabels([ENG_LABEL.get(e, e) for e in engs])
    ax.set_yscale("log"); ax.set_ylabel("Total wall time, TPC-DS suite (s, log)")
    sf_lbl = ", ".join(f"SF{s}" for s in sfs)
    ax.set_title(f"TPC-DS suite total: warehouse vs lakehouse ({sf_lbl}, 3-node cluster)")
    ax.grid(alpha=0.3, axis="y")
    ax.set_ylim(top=ax.get_ylim()[1] * 2)        # headroom for value labels
    _save(fig, "eval_tpcds_suite_total")


def _pivot_doris_iceberg(df, sf):
    g = agg_ok(df)
    g = g[g["sf"] == sf]
    p = g.pivot_table(index="query_id", columns="engine", values="elapsed_ms")
    return p.dropna(subset=[c for c in ("doris", "spark_iceberg") if c in p.columns])


def fig_scatter(df, sf, name):
    p = _pivot_doris_iceberg(df, sf)
    if p.empty or "doris" not in p or "spark_iceberg" not in p:
        print(f"[viz] need both engines at SF{sf}; skip {name}"); return
    p.to_csv(CSV_DIR / f"tpcds_perquery_sf{sf}.csv")
    fig, ax = plt.subplots(figsize=(5.5, 5.5))
    ax.scatter(p["doris"], p["spark_iceberg"], s=18, alpha=0.7, color="#444")
    lo = max(1, min(p["doris"].min(), p["spark_iceberg"].min()) * 0.7)
    hi = max(p["doris"].max(), p["spark_iceberg"].max()) * 1.3
    ax.plot([lo, hi], [lo, hi], "grey", lw=0.8, label="equal")
    ax.set_xscale("log"); ax.set_yscale("log"); ax.set_xlim(lo, hi); ax.set_ylim(lo, hi)
    ax.set_xlabel("Doris latency (ms, log)"); ax.set_ylabel("Iceberg/Spark latency (ms, log)")
    ax.set_title(f"Per-query latency, SF{sf} (above line = Iceberg slower)")
    ax.grid(alpha=0.3); ax.legend()
    _save(fig, name)


def fig_speedup(df, sf, name):
    p = _pivot_doris_iceberg(df, sf)
    if p.empty or "doris" not in p or "spark_iceberg" not in p:
        print(f"[viz] need both engines at SF{sf}; skip {name}"); return
    ratio = (p["spark_iceberg"] / p["doris"]).replace([np.inf, -np.inf], np.nan).dropna()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(np.log10(ratio), bins=24, color="#2ca02c", alpha=0.8)
    ax.axvline(0, color="grey", lw=1)
    med = ratio.median()
    ax.set_xlabel("log10(Iceberg / Doris latency)  (0 = parity)")
    ax.set_ylabel("queries")
    ax.set_title(f"Per-query slowdown SF{sf} (median Iceberg/Doris = {med:.1f}x)")
    ax.grid(alpha=0.3, axis="y")
    _save(fig, name)


def fig_success(df):
    if df.empty:
        return
    g = (df.groupby(["engine", "sf", "status"]).size()
         .unstack(fill_value=0).reset_index())
    g.to_csv(CSV_DIR / "tpcds_success.csv", index=False)
    cells = [f"{e}\nSF{s}" for e, s in zip(g["engine"], g["sf"])]
    x = np.arange(len(cells))
    fig, ax = plt.subplots(figsize=(7.5, 4))
    okv = g["OK"] if "OK" in g else np.zeros(len(g))
    bottom = okv.copy().astype(float)
    ax.bar(x, okv, 0.6, color="#4CAF50", label="OK")
    for st, col in [("FAIL", "#F44336"), ("TIMEOUT", "#FF9800")]:
        if st in g:
            ax.bar(x, g[st], 0.6, bottom=bottom, color=col, label=st)
            bottom += g[st]
    ax.set_xticks(x); ax.set_xticklabels(cells, fontsize=8)
    ax.set_ylabel("queries"); ax.set_title("TPC-DS query success per engine / SF")
    ax.grid(alpha=0.3, axis="y"); ax.legend()
    _save(fig, "eval_tpcds_success")


# on-disk footprint of the loaded TPC-DS tables (not in tpcds_results; measured live,
# single replica). Codec matters: Doris defaults to LZ4, Iceberg/Spark Parquet to ZSTD,
# so we also measure ZSTD-recompressed Doris copies (tpcds_z1 / tpcds_z10) for a fair,
# codec-matched comparison. Doris SF1 -> db `tpcds`, SF10 -> `tpcds_sf10`.
DORIS_LZ4_DB = {1: "tpcds", 10: "tpcds_sf10"}
DORIS_ZSTD_DB = {1: "tpcds_z1", 10: "tpcds_z10"}
ICE_TPCDS_PREFIX = {1: "lakehouse/iceberg/tpcds_sf1/", 10: "lakehouse/iceberg/tpcds_sf10/"}


def _doris_db_gib(db):
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS)
    with conn.cursor() as c:
        c.execute("SELECT coalesce(sum(data_length),0) FROM information_schema.tables "
                  "WHERE table_schema=%s", (db,))
        b = c.fetchone()[0]
    conn.close()
    return float(b) / 2**30


def _ice_prefix_gib(prefix):
    import boto3
    from botocore.client import Config
    s3 = boto3.client("s3", endpoint_url="http://stackie1:9000", aws_access_key_id="stackie",
                      aws_secret_access_key=DORIS_PASS,
                      config=Config(s3={"addressing_style": "path"}))
    b = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket="stackie", Prefix=prefix):
        for o in page.get("Contents", []):
            b += o["Size"]
    return float(b) / 2**30


# Codec-controlled on-disk footprint (GiB, single replica). Values are MEASURED by
# tpcds/bench/measure_storage_codec.py into results/tables/tpcds_storage_codec.csv and
# loaded here. Every table is built with an EXPLICIT compression codec (never the engine
# default): Doris via tpcds/prep/gen_doris_schema.py (compression=lz4|zstd, repl=1), Iceberg
# via tpcds/prep/load_iceberg.py --codec (write.parquet.compression-codec; zstd pinned to
# level 3 to match the "ZSTD-3" label).
#   Why explicit codecs matter: Doris FE default_compression_type = ZSTD, so a Doris table
#   with no explicit `compression` silently lands as ZSTD. The earlier figure's "Doris
#   LZ4-HC9" bar was therefore actually ZSTD -- identical to the "Doris ZSTD" bar (that is
#   why both read 0.30/3.01/5.80). Genuine LZ4 differs (it is larger; zstd wins most on the
#   string-heavy dimensions, ~even on the numeric fact tables).
# Fallback values (used only for cells the CSV does not cover) are the last measured run.
_STORAGE_FALLBACK = {
    ("Doris", "LZ4"):            {1: 0.311, 10: None, 20: None},
    ("Doris", "ZSTD-3"):         {1: 0.298, 10: None, 20: None},
    ("Iceberg/Spark", "LZ4"):    {1: None, 10: None, 20: None},
    ("Iceberg/Spark", "ZSTD-3"): {1: None, 10: None, 20: None},
}
_CODEC_LABEL = {"lz4": "LZ4", "zstd": "ZSTD-3"}
_ENG_LABEL_S = {"doris": "Doris", "iceberg": "Iceberg/Spark"}


def _storage_codec_gib():
    """{(engine_label, codec_label): {sf: gib}} from the measured CSV, falling back to the
    last-measured constants for any cell the CSV does not cover."""
    import copy
    grid = copy.deepcopy(_STORAGE_FALLBACK)
    csv = CSV_DIR / "tpcds_storage_codec.csv"
    if csv.exists():
        for _, r in pd.read_csv(csv).iterrows():
            key = (_ENG_LABEL_S.get(r["engine"]), _CODEC_LABEL.get(r["codec"]))
            if key[0] and key[1]:
                grid.setdefault(key, {})[int(r["sf"])] = float(r["total_gib"])
    return grid


def fig_storage():
    """Chapter-8 fig_olap_storage style: codec-controlled on-disk GiB per (engine, codec),
    SF1/SF10 as solid/hatch. Doris LZ4 and ZSTD are genuinely different codecs now
    (set explicitly per table); the FE default is ZSTD, so the old single-codec figure
    showed ZSTD twice."""
    STORAGE_CODEC_GIB = _storage_codec_gib()
    cats = [("Doris\nLZ4", "doris"), ("Doris\nZSTD-3", "doris"),
            ("Iceberg/Spark\nLZ4", "spark_iceberg"), ("Iceberg/Spark\nZSTD-3", "spark_iceberg")]
    keys = [("Doris", "LZ4"), ("Doris", "ZSTD-3"),
            ("Iceberg/Spark", "LZ4"), ("Iceberg/Spark", "ZSTD-3")]
    pd.DataFrame([(f"{e} {c}", sf, v) for (e, c), m in STORAGE_CODEC_GIB.items()
                  for sf, v in m.items()],
                 columns=["category", "sf", "gib"]).to_csv(CSV_DIR / "tpcds_storage.csv", index=False)
    sfs = [1, 10]; x = np.arange(len(cats)); w = 0.8 / len(sfs)
    fig, ax = plt.subplots(figsize=(8, 4.3))
    for j, sf in enumerate(sfs):
        for i, ((eng_codec), (_lbl, col)) in enumerate(zip(keys, cats)):
            v = STORAGE_CODEC_GIB.get(eng_codec, {}).get(sf)
            xi = x[i] + (j - (len(sfs) - 1) / 2) * w
            if v is None:
                ax.text(xi, 0.12, "N/A", ha="center", va="bottom", fontsize=8,
                        rotation=90, color="#888")
                continue
            ax.bar(xi, v, w, color=CH8_COLOR.get(col, "#888"), edgecolor="black",
                   linewidth=0.8, hatch=SF_HATCH.get(sf, ""))
            ax.text(xi, v, f"{v:.2f}", ha="center", va="bottom", fontsize=8)
    from matplotlib.patches import Patch
    handles = [Patch(facecolor="white", edgecolor="black", hatch=SF_HATCH.get(sf, ""),
                     label=f"SF{sf}") for sf in sfs]
    ax.legend(handles=handles, title="scale factor", loc="upper left")
    ax.set_xticks(x); ax.set_xticklabels([c[0] for c in cats], fontsize=9)
    ax.set_ylabel("On-disk footprint (GiB, single copy)")
    ax.set_title("TPC-DS storage footprint, codec-controlled (SF1, SF10)\n"
                 "Explicit per-table codec (Doris FE default is ZSTD); ZSTD beats LZ4, "
                 "most on string-heavy columns")
    ax.grid(alpha=0.3, axis="y")
    ax.set_ylim(top=ax.get_ylim()[1] * 1.18)
    _save(fig, "eval_tpcds_storage")


def main():
    ap = argparse.ArgumentParser(description="TPC-DS figures from ufms.tpcds_results")
    ap.add_argument("--run-prefix", default="", help="restrict to run_id LIKE '<prefix>%%'")
    args = ap.parse_args()
    df = fetch_df(args.run_prefix)
    if df.empty:
        print("No tpcds_results rows; run smoke.py + load_tpcds_results.py first.")
        return
    for c in ("sf", "elapsed_ms", "row_count", "rep"):
        if c in df:
            df[c] = pd.to_numeric(df[c], errors="coerce")
    print(f"Loaded {len(df)} tpcds_results rows "
          f"(engines={sorted(df.engine.dropna().unique())}, sf={sorted(df.sf.dropna().unique())}).")
    fig_suite_total(df)
    fig_success(df)
    fig_storage()
    sfs = sorted(int(s) for s in agg_ok(df)["sf"].dropna().unique())
    # per-SF scatter + slowdown so every scale is visible (SF1 and SF10)
    for sf in sfs:
        fig_scatter(df, sf, f"eval_tpcds_scatter_sf{sf}")
        fig_speedup(df, sf, f"eval_tpcds_speedup_sf{sf}")
    # canonical (largest SF) names kept for the thesis figure references
    if sfs:
        fig_scatter(df, max(sfs), "eval_tpcds_scatter")
        fig_speedup(df, max(sfs), "eval_tpcds_speedup")
    print(f"Figures -> {FIG_DIR}")


if __name__ == "__main__":
    main()
