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


def fig_suite_total(df):
    g = agg_ok(df)
    if g.empty:
        print("[viz] no OK rows; skip suite_total"); return
    tot = g.groupby(["engine", "sf"])["elapsed_ms"].sum().reset_index()
    tot["total_s"] = tot["elapsed_ms"] / 1000.0
    tot.to_csv(CSV_DIR / "tpcds_suite_total.csv", index=False)
    sfs = sorted(tot["sf"].unique()); engs = sorted(tot["engine"].unique())
    x = np.arange(len(sfs)); w = 0.8 / max(len(engs), 1)
    fig, ax = plt.subplots(figsize=(7, 4))
    for i, e in enumerate(engs):
        sub = tot[tot["engine"] == e].set_index("sf").reindex(sfs)
        ax.bar(x + (i - (len(engs) - 1) / 2) * w, sub["total_s"], w,
               color=ENG_COLOR.get(e, "#555"), label=ENG_LABEL.get(e, e))
    ax.set_xticks(x); ax.set_xticklabels([f"SF{s}" for s in sfs])
    ax.set_yscale("log"); ax.set_ylabel("Suite total query time (s, log)")
    ax.set_title("TPC-DS suite total: warehouse vs lakehouse")
    ax.grid(alpha=0.3, axis="y"); ax.legend()
    _save(fig, "eval_tpcds_suite_total")


def _pivot_doris_iceberg(df, sf):
    g = agg_ok(df)
    g = g[g["sf"] == sf]
    p = g.pivot_table(index="query_id", columns="engine", values="elapsed_ms")
    return p.dropna(subset=[c for c in ("doris", "spark_iceberg") if c in p.columns])


def fig_scatter(df):
    sfs = sorted(agg_ok(df)["sf"].unique())
    sf = max(sfs) if sfs else None
    if sf is None:
        print("[viz] no data; skip scatter"); return
    p = _pivot_doris_iceberg(df, sf)
    if p.empty or "doris" not in p or "spark_iceberg" not in p:
        print("[viz] need both engines; skip scatter"); return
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
    _save(fig, "eval_tpcds_scatter")


def fig_speedup(df):
    sfs = sorted(agg_ok(df)["sf"].unique())
    sf = max(sfs) if sfs else None
    if sf is None:
        return
    p = _pivot_doris_iceberg(df, sf)
    if p.empty or "doris" not in p or "spark_iceberg" not in p:
        print("[viz] need both engines; skip speedup"); return
    ratio = (p["spark_iceberg"] / p["doris"]).replace([np.inf, -np.inf], np.nan).dropna()
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(np.log10(ratio), bins=24, color="#2ca02c", alpha=0.8)
    ax.axvline(0, color="grey", lw=1)
    med = ratio.median()
    ax.set_xlabel("log10(Iceberg / Doris latency)  (0 = parity)")
    ax.set_ylabel("queries")
    ax.set_title(f"Per-query slowdown SF{sf} (median Iceberg/Doris = {med:.1f}x)")
    ax.grid(alpha=0.3, axis="y")
    _save(fig, "eval_tpcds_speedup")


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
    fig_scatter(df)
    fig_speedup(df)
    fig_success(df)
    print(f"Figures -> {FIG_DIR}")


if __name__ == "__main__":
    main()
