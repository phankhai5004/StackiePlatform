"""
Streamlit live dashboard: Kafka -> Spark -> Doris (live_cells / live_metrics),
rendered with pydeck H3HexagonLayer so every cell is drawn as its TRUE H3
hexagon, colored by events per second on a FIXED log scale (see DENSITY_MIN_RATE /
DENSITY_MAX_RATE) so a colour means the same thing on every refresh and at every
smoothing window. Pick a cell from the sidebar to highlight it and zoom in.

Run:
    uv run streamlit run dashboard/live_app.py --server.address 0.0.0.0 --server.port 8501
or: ./cluster/live_demo.sh streamlit

Set DORIS_HOST/DORIS_PORT to point somewhere other than the configured FE, e.g. to
run this from the workstation over the VPN against bd: DORIS_HOST=10.1.11.6.
"""
import os

import pymysql
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.colors as mcolors
import matplotlib.colorbar  # noqa: F401  (registers matplotlib.colorbar.ColorbarBase)
import matplotlib.pyplot as plt
import pydeck as pdk
import streamlit as st

from stackie.common import (DORIS_DB, DORIS_FE, DORIS_MYSQL_PORT, DORIS_PASS,
                            DORIS_USER)

DORIS = dict(host=os.environ.get("DORIS_HOST", DORIS_FE),
             port=int(os.environ.get("DORIS_PORT", DORIS_MYSQL_PORT)),
             user=DORIS_USER, password=DORIS_PASS, database=DORIS_DB,
             charset="utf8mb4")
HCMC = dict(lat=10.78, lon=106.68, zoom=10.5)

st.set_page_config(page_title="HCMC Bus GPS — Live H3", layout="wide")


def q(sql, params=None):
    c = pymysql.connect(**DORIS)
    try:
        return pd.read_sql(sql, c, params=params)
    finally:
        c.close()


CMAP = matplotlib.colormaps["plasma"]

# FIXED colour scale, in events per second per H3 cell. It is deliberately not
# derived from the data on screen: a per-refresh Normalize(min, max) recoloured the
# whole map every 5 s tick, so a cell changed colour when some OTHER cell got busier
# and nothing was comparable across time or across smoothing windows.
#
# Log-spaced because the density is heavy-tailed over ~3.5 decades: over a 60 s
# window the live cells measure p50 22, p90 286, p99 2101, max 15975 events. On a
# linear ramp the median cell lands at 0.1% and ~90% of the map is one flat colour.
#
# Bounds sized for the demo's default RATE=3000: busiest cell ~266 ev/s
# (15975 / 60 s), median ~0.37 ev/s. The ceiling is tied to the producer rate --
# running at RATE=10000 scales every cell ~3.3x, so raise DENSITY_MAX_RATE to match
# or the top of the map saturates.
DENSITY_MIN_RATE = 0.1
DENSITY_MAX_RATE = 300.0
NORM = mcolors.LogNorm(vmin=DENSITY_MIN_RATE, vmax=DENSITY_MAX_RATE, clip=True)


def fill_colors(rate: pd.Series):
    return [[int(r * 255), int(g * 255), int(b * 255), 180]
            for r, g, b, _ in (CMAP(NORM(v)) for v in rate)]


@st.cache_resource
def colorbar_fig():
    # identical on every refresh now that the scale is fixed, so build it once
    fig, ax = plt.subplots(figsize=(7, 0.45))
    fig.subplots_adjust(bottom=0.55, top=0.95, left=0.04, right=0.96)
    cb = matplotlib.colorbar.ColorbarBase(
        ax, cmap=CMAP, norm=NORM, orientation="horizontal",
        ticks=[0.1, 1, 10, 100, 300], format="%g")
    cb.set_label("events per second per H3 cell, fixed log scale  "
                 "(dark = quiet, yellow = most crowded)", fontsize=8)
    cb.ax.tick_params(labelsize=7)
    return fig


st.title("HCMC Bus GPS — Live H3 density")
st.caption("Kafka → Spark Structured Streaming → Doris → Streamlit. "
           "Each hexagon is a real H3 res-8 cell, colored by GPS events over a "
           "trailing sliding window (so density changes smoothly, not per 5 s batch).")

# ── widgets live OUTSIDE the fragment (fragments can't create widgets in outer
#    containers). The map fragment reads choices from session_state. ──────────
_pick = q("SELECT DISTINCT cell_id FROM live_cells "
          "WHERE ts >= NOW() - INTERVAL 5 MINUTE ORDER BY cell_id")
_options = ["All"] + (_pick["cell_id"].tolist() if not _pick.empty else [])
st.sidebar.selectbox("H3 cell (type to search)", _options, index=0, key="cell_sel")
st.sidebar.caption(f"{max(len(_options) - 1, 0)} cells seen in last 5 min")
st.sidebar.slider("Smoothing window (seconds)", min_value=5, max_value=300,
                  value=60, step=5, key="win_s",
                  help="Density is summed over this trailing window. Larger = "
                       "smoother / slower change; 5 s = raw per-batch (spiky).")


@st.fragment(run_every="5s")
def render():
    sel = st.session_state.get("cell_sel", "All")
    win = int(st.session_state.get("win_s", 60))
    # trailing sliding window: sum the per-5s batch counts over the last `win`
    # seconds. Each refresh swaps out only 5 s of the window -> gradual change.
    cells = q(f"""
        SELECT cell_id, AVG(lat) AS lat, AVG(lon) AS lon,
               SUM(cnt) AS cnt, MAX(n_vehicles) AS n_vehicles,
               AVG(avg_speed) AS avg_speed
        FROM live_cells
        WHERE ts >= NOW() - INTERVAL {win} SECOND
        GROUP BY cell_id
        ORDER BY cnt DESC
    """)
    metrics = q("SELECT ts, events, active_vehicles, ingest_lag_ms, top_cell "
                "FROM live_metrics ORDER BY ts DESC LIMIT 1")

    if cells.empty:
        st.warning("No live data yet. Is the pipeline running? "
                   "(`./cluster/live_demo.sh start`)")
        return

    m = metrics.iloc[0] if not metrics.empty else None
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Events / 5 s", f"{int(m.events):,}" if m is not None else "—")
    c2.metric("Active vehicles", int(m.active_vehicles) if m is not None else "—")
    c3.metric("Ingest lag",
              f"{m.ingest_lag_ms:.0f} ms" if m is not None and m.ingest_lag_ms is not None else "—")
    c4.metric("Active cells", len(cells))

    cells = cells.copy()
    # colour by rate, not by raw count: the count scales with the smoothing window,
    # the rate does not, so the fixed scale stays valid at every slider position
    cells["rate"] = (cells["cnt"] / win).clip(DENSITY_MIN_RATE, DENSITY_MAX_RATE).round(2)
    cells["fill"] = fill_colors(cells["rate"])

    top = cells.iloc[0]
    st.markdown(f"**Most crowded now:** `{top.cell_id}` — "
                f"{top.rate:.1f} events/s ({int(top.cnt)} events over {win} s), "
                f"{int(top.n_vehicles)} vehicles")
    st.pyplot(colorbar_fig(), width="stretch")

    view = pdk.ViewState(latitude=HCMC["lat"], longitude=HCMC["lon"], zoom=HCMC["zoom"])
    layers = [
        pdk.Layer(
            "H3HexagonLayer", data=cells, get_hexagon="cell_id",
            get_fill_color="fill", get_line_color=[60, 60, 60],
            line_width_min_pixels=1, stroked=True, filled=True,
            extruded=False, pickable=True, auto_highlight=True,
        )
    ]

    if sel != "All":
        row = cells[cells["cell_id"] == sel]
        if row.empty:
            # cell not in the current 5 s window: fall back to its latest window
            row = q("SELECT cell_id, lat, lon, cnt, n_vehicles, avg_speed "
                    "FROM live_cells WHERE cell_id=%s "
                    "AND ts=(SELECT MAX(ts) FROM live_cells WHERE cell_id=%s)",
                    (sel, sel))
        if not row.empty:
            r = row.iloc[0]
            layers.append(pdk.Layer(
                "H3HexagonLayer", data=row, get_hexagon="cell_id",
                get_fill_color=[57, 255, 20, 220], get_line_color=[255, 255, 255],
                line_width_min_pixels=3, stroked=True, filled=True, extruded=False,
            ))
            view = pdk.ViewState(latitude=float(r.lat), longitude=float(r.lon), zoom=13.5)
            st.success(
                f"**Selected {sel}** — events: {int(r.cnt)}, "
                f"vehicles: {int(r.n_vehicles)}, avg speed: {r.avg_speed:.1f} km/h")

    st.pydeck_chart(pdk.Deck(
        layers=layers, initial_view_state=view,
        map_provider="carto", map_style="light",
        tooltip={"html": "<b>{cell_id}</b><br/>rate: {rate} ev/s<br/>"
                          "events: {cnt}<br/>vehicles: {n_vehicles}"},
    ), width="stretch")

    with st.expander("Top-15 busiest cells (current window)"):
        st.dataframe(
            cells[["cell_id", "rate", "cnt", "n_vehicles", "avg_speed"]].head(15),
            hide_index=True, width="stretch",
            column_config={"rate": st.column_config.NumberColumn(
                "ev/s", format="%.1f", help="events per second, the colour scale")})


render()
