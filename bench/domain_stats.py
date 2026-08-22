#!/usr/bin/env python3
"""
Domain workload characterisation for thesis Chapter 2, measured from stackie.gps_raw.

Every statistic here exists because a later benchmark axis leans on it, so the domain
chapter can state the property and the results chapter can cite it back:

  cadence     per-vehicle rows/active-day over June (bbox) -> the dense/sparse composition
              factor of the size x cadence grid. Uses the SAME thresholds the datasets were
              actually built with (bench/build_shared_dataset.py).
  repetition  consecutive-row deltas per band (LAG over vehicle ordered by time) + idle
              share -> the value repetition that Doris's key-sorted storage collapses, i.e.
              the footprint mechanism.
  growth      daily event volume Jan-Jun -> the unbounded master-data growth that makes
              per-row density and the longevity axis matter.
  columns     per-column cardinality / null / constant share on one day -> why the layout
              is day-partitioned and sorted by (vehicle, event_t).

Writes:
  thesis_report/graphics/Domain/domain_workload.pdf (+ .png)   3-panel figure
  results/domain_tables/*.csv                                  the numbers behind it

  uv run python bench/domain_stats.py
  uv run python bench/domain_stats.py --host 10.1.11.6      # bd, without the stackie1 alias
"""
import argparse
import hashlib
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pymysql

sys.path.insert(0, str(Path(__file__).parent.parent))
from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

ROOT = Path(__file__).resolve().parent.parent
FIG_DIR = ROOT / "thesis_report" / "graphics" / "Domain"
CSV_DIR = ROOT / "results" / "domain_tables"
FIG_DIR.mkdir(parents=True, exist_ok=True)
CSV_DIR.mkdir(parents=True, exist_ok=True)

# Band definition: identical to bench/build_shared_dataset.py so the chapter states the
# thresholds the grid datasets were really built with. Do not retune these here.
DENSE_MIN_RPD, SPARSE_MAX_RPD = 4500, 3200
BAND_START, BAND_END = "2025-06-01", "2025-06-30"
BBOX = "x BETWEEN 106.30 AND 107.05 AND y BETWEEN 10.35 AND 11.20"

BAND_COLORS = {"dense": "#d62728", "sparse": "#1f77b4"}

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

HOST = DORIS_FE


def read_sql(sql, db="stackie", params=None):
    conn = pymysql.connect(host=HOST, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database=db, charset="utf8mb4")
    try:
        return pd.read_sql(sql, conn, params=params)
    finally:
        conn.close()


# -- 1. cadence: per-vehicle reporting rate, the composition factor of the grid -----------

def q_cadence():
    print("[1] per-vehicle cadence over June (bbox) ...", flush=True)
    df = read_sql(
        "SELECT vehicle, count(*) rows_total, count(DISTINCT event_date) active_days, "
        "count(*)/count(DISTINCT event_date) rpd "
        f"FROM gps_raw WHERE event_date BETWEEN %s AND %s AND {BBOX} "
        "GROUP BY vehicle", params=(BAND_START, BAND_END))
    df["rpd"] = df["rpd"].astype(float)
    # NB: rows/active-day is not an inter-report gap. 86400/rpd would assume a bus reports
    # around the clock; it is in service for part of the day, so the real gap is shorter.
    # The measured gap comes from consecutive timestamps in q_repetition().
    df["band"] = np.where(df.rpd >= DENSE_MIN_RPD, "dense",
                          np.where(df.rpd <= SPARSE_MAX_RPD, "sparse", "middle"))
    df.to_csv(CSV_DIR / "domain_cadence.csv", index=False)
    n = df.band.value_counts()
    print(f"    {len(df)} vehicles: dense {n.get('dense', 0)}, "
          f"sparse {n.get('sparse', 0)}, dropped middle {n.get('middle', 0)}")
    for b in ("dense", "sparse"):
        s = df[df.band == b]
        if len(s):
            print(f"    {b}: median rpd {s.rpd.median():.0f}")
    return df


# -- 2. repetition: what the sorted-key encoder actually sees -----------------------------

def q_repetition(cadence, day, sample_vehicles):
    """Per band, on one day: consecutive-row deltas within each vehicle's ordered track.

    Bounded on purpose (one day x a vehicle sample), never a scan of the 1B-row table.
    """
    print(f"[2] consecutive-row deltas on {day} ...", flush=True)
    rows = []
    for band in ("dense", "sparse"):
        # Deterministic md5 order, the same draw bench/build_shared_dataset.py uses to build
        # the grid datasets. Taking the top-N by reporting rate instead would sample the
        # extreme of each band rather than the band, and would not match tab:scale-datasets.
        veh = cadence[cadence.band == band].copy()
        veh["_ord"] = veh.vehicle.map(lambda v: hashlib.md5(v.encode()).hexdigest())
        veh = veh.sort_values("_ord").vehicle.head(sample_vehicles).tolist()
        if not veh:
            print(f"    {band}: no vehicles in band, skipped")
            continue
        inlist = ",".join("'%s'" % v.replace("'", "''") for v in veh)
        # OVER(...) inlined per column: Doris does not accept a named WINDOW clause.
        w = "(PARTITION BY vehicle ORDER BY cast(datetime AS bigint))"
        df = read_sql(
            "SELECT vehicle, speed, "
            f"abs(x - LAG(x) OVER {w}) dx, "
            f"abs(y - LAG(y) OVER {w}) dy, "
            "abs(cast(datetime AS bigint) - "
            f"LAG(cast(datetime AS bigint)) OVER {w}) dt "
            f"FROM gps_raw WHERE event_date = %s AND vehicle IN ({inlist}) AND {BBOX}",
            params=(day,))
        # Doris returns these expressions as strings over the MySQL protocol.
        for c in ("dx", "dy", "dt", "speed"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        df = df.dropna(subset=["dx", "dy"])
        df["band"] = band
        df["moved"] = (df.dx > 0) | (df.dy > 0)
        rows.append(df)
        print(f"    {band}: {len(df)} consecutive pairs over {len(veh)} vehicles | "
              f"median dx {df.dx.median():.6g}, dy {df.dy.median():.6g} | "
              f"identical-position pairs {100 * (~df.moved).mean():.1f}% | "
              f"speed<=1 {100 * (df.speed <= 1).mean():.1f}% | "
              f"median dt {df.dt.median():.0f}s")
    if not rows:
        return pd.DataFrame()
    out = pd.concat(rows, ignore_index=True)
    summary = (out.groupby("band")
                  .agg(pairs=("dx", "size"),
                       median_dx=("dx", "median"), median_dy=("dy", "median"),
                       p75_dx=("dx", lambda s: s.quantile(0.75)),
                       identical_pos_share=("moved", lambda s: 1 - s.mean()),
                       idle_share=("speed", lambda s: (s <= 1).mean()),
                       median_gap_s=("dt", "median"))
                  .reset_index())
    summary.to_csv(CSV_DIR / "domain_repetition.csv", index=False)
    # per-pair frame kept so --from-csv can redraw panel (b) without re-querying
    out[["band", "dx", "dy", "moved"]].to_csv(CSV_DIR / "domain_pairs.csv", index=False)
    print(summary.to_string(index=False))
    return out


# -- 3. growth: the master data grows with the fleet, forever ----------------------------

def q_growth():
    print("[3] daily event volume ...", flush=True)
    df = read_sql("SELECT event_date, count(*) rows_total, "
                  "count(DISTINCT vehicle) vehicles FROM gps_raw "
                  "GROUP BY event_date ORDER BY event_date")
    df["event_date"] = pd.to_datetime(df["event_date"])
    df.to_csv(CSV_DIR / "domain_growth.csv", index=False)
    print(f"    {len(df)} days, {df.rows_total.sum():,} rows, "
          f"median {df.rows_total.median():,.0f} rows/day, "
          f"max fleet {df.vehicles.max()} vehicles/day")
    return df


# -- 4. columns: cardinality, nulls, constants -> why this sort order and partition -------

COLS = ["vehicle", "driver", "datetime", "speed", "x", "y", "z", "heading",
        "ignition", "aircon", "door_up", "door_down", "sos", "working",
        "analog1", "analog2"]


def q_columns(day):
    print(f"[4] per-column characteristics on {day} ...", flush=True)
    # APPROX_COUNT_DISTINCT: exact COUNT(DISTINCT) over 16 columns of a ~9M-row day is a
    # heavy MPP shuffle, and the chapter only reads these as orders of magnitude.
    sel = ["count(*) n"]
    for c in COLS:
        sel.append(f"APPROX_COUNT_DISTINCT(`{c}`) nd_{c}")
        sel.append(f"count(`{c}`) nn_{c}")
    df = read_sql(f"SELECT {', '.join(sel)} FROM gps_raw WHERE event_date = %s",
                  params=(day,))
    n = int(df["n"].iloc[0])
    out = pd.DataFrame({
        "column": COLS,
        "distinct": [int(df[f"nd_{c}"].iloc[0]) for c in COLS],
        "null_share": [1 - int(df[f"nn_{c}"].iloc[0]) / n for c in COLS],
    })
    out["rows"] = n
    out["distinct_per_row"] = out["distinct"] / n
    out.to_csv(CSV_DIR / "domain_columns.csv", index=False)
    print(out.to_string(index=False))
    return out


# -- figure -------------------------------------------------------------------------------

def figure(cadence, rep, growth):
    fig, axes = plt.subplots(1, 3, figsize=(13.5, 3.8))

    # (a) cadence: the bimodality the grid's composition factor rests on
    ax = axes[0]
    r = cadence.rpd.clip(upper=cadence.rpd.quantile(0.995))
    ax.hist(r, bins=60, color="#7f7f7f", edgecolor="white", linewidth=0.4)
    ax.axvspan(SPARSE_MAX_RPD, DENSE_MIN_RPD, color="0.85", zorder=0)
    ax.axvline(SPARSE_MAX_RPD, color=BAND_COLORS["sparse"], ls="--", lw=1.4)
    ax.axvline(DENSE_MIN_RPD, color=BAND_COLORS["dense"], ls="--", lw=1.4)
    top = ax.get_ylim()[1]
    ax.set_ylim(0, top * 1.18)          # headroom so the band labels clear the bars
    ax.text(SPARSE_MAX_RPD * 0.94, top * 1.13, f"sparse $\\leq${SPARSE_MAX_RPD}",
            ha="right", va="top", fontsize=8, color=BAND_COLORS["sparse"])
    ax.text(DENSE_MIN_RPD * 1.06, top * 1.13, f"dense $\\geq${DENSE_MIN_RPD}",
            ha="left", va="top", fontsize=8, color=BAND_COLORS["dense"])
    ax.text((SPARSE_MAX_RPD + DENSE_MIN_RPD) / 2, top * 0.92, "dropped",
            ha="center", va="top", fontsize=8, color="0.25", rotation=90,
            bbox=dict(fc="white", ec="none", pad=1.2, alpha=0.85))
    ax.set_xlabel("rows per active day")
    ax.set_ylabel("vehicles")
    ax.set_title("(a) Reporting cadence per vehicle")

    # (b) repetition: how often a vehicle's position does not change between reports
    ax = axes[1]
    if len(rep):
        for band, g in rep.groupby("band"):
            d = np.sort(np.maximum(g.dx.values, g.dy.values))
            ax.plot(np.maximum(d, 1e-7), np.arange(1, len(d) + 1) / len(d),
                    color=BAND_COLORS[band], lw=1.6,
                    label=f"{band} ({100 * (1 - g.moved.mean()):.0f}% identical)")
        ax.set_xscale("log")
        ax.legend(loc="lower right")
    ax.set_xlabel("max(|$\\Delta$lon|, |$\\Delta$lat|) between consecutive reports (deg)")
    ax.set_ylabel("cumulative share of pairs")
    ax.set_title("(b) Position change between reports")

    # (c) growth: the master data the storage layer must carry forever
    ax = axes[2]
    ax.plot(growth.event_date, growth.rows_total / 1e6, color="#2ca02c", lw=1.2)
    ax.set_xlabel("date")
    ax.set_ylabel("events per day (millions)")
    ax.set_title("(c) Daily ingest volume")
    ax.tick_params(axis="x", rotation=30)
    for lbl in ax.get_xticklabels():
        lbl.set_ha("right")

    fig.tight_layout()
    for ext in ("pdf", "png"):
        fig.savefig(FIG_DIR / f"domain_workload.{ext}")
    plt.close(fig)
    print(f"[fig] {FIG_DIR / 'domain_workload.pdf'}")


def main():
    global HOST
    ap = argparse.ArgumentParser()
    ap.add_argument("--host", default=DORIS_FE,
                    help="Doris FE host (bd: 10.1.11.6, if the stackie1 alias is gone)")
    ap.add_argument("--day", default="2025-06-20",
                    help="single day used for the delta and column statistics")
    ap.add_argument("--sample-vehicles", type=int, default=40,
                    help="vehicles per band for the delta statistics")
    ap.add_argument("--from-csv", action="store_true",
                    help="redraw the figure from results/domain_tables/ without re-querying")
    args = ap.parse_args()
    HOST = args.host

    if args.from_csv:
        cadence = pd.read_csv(CSV_DIR / "domain_cadence.csv")
        rep = pd.read_csv(CSV_DIR / "domain_pairs.csv")
        growth = pd.read_csv(CSV_DIR / "domain_growth.csv",
                             parse_dates=["event_date"])
    else:
        cadence = q_cadence()
        rep = q_repetition(cadence, args.day, args.sample_vehicles)
        growth = q_growth()
        q_columns(args.day)
    figure(cadence, rep, growth)


if __name__ == "__main__":
    main()
