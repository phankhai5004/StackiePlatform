"""
Streamlit live dashboard: Kafka -> Spark -> Doris (live_cells / live_metrics),
rendered with pydeck H3HexagonLayer so every cell is drawn as its TRUE H3
hexagon, colored by the current 5 s event count. Pick a cell from the sidebar
to highlight it and zoom in.

Run:
    uv run streamlit run dashboard/live_app.py --server.address 0.0.0.0 --server.port 8501
or: ./cluster/live_demo.sh streamlit
"""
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

DORIS = dict(host="stackie1", port=9030, user="root",
             password="Stackie@DATN253", database="ufms", charset="utf8mb4")
HCMC = dict(lat=10.78, lon=106.68, zoom=10.5)

st.set_page_config(page_title="HCMC Bus GPS — Live H3", layout="wide")


def q(sql):
    c = pymysql.connect(**DORIS)
    try:
        return pd.read_sql(sql, c)
    finally:
        c.close()


CMAP = matplotlib.colormaps["plasma"]


def fill_colors(cnt: pd.Series, norm):
    return [[int(r * 255), int(g * 255), int(b * 255), 180]
            for r, g, b, _ in (CMAP(norm(v)) for v in cnt)]


def colorbar_fig(norm):
    fig, ax = plt.subplots(figsize=(7, 0.45))
    fig.subplots_adjust(bottom=0.55, top=0.95, left=0.04, right=0.96)
    cb = matplotlib.colorbar.ColorbarBase(
        ax, cmap=CMAP, norm=norm, orientation="horizontal")
    cb.set_label("events per H3 cell over trailing window  (dark = quiet, yellow = most crowded)",
                 fontsize=8)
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
    norm = mcolors.Normalize(vmin=float(cells["cnt"].min()),
                             vmax=float(max(cells["cnt"].max(), 1)))
    cells["fill"] = fill_colors(cells["cnt"], norm)

    top = cells.iloc[0]
    st.markdown(f"**Most crowded now:** `{top.cell_id}` — "
                f"{int(top.cnt)} events, {int(top.n_vehicles)} vehicles")
    _cbfig = colorbar_fig(norm)
    st.pyplot(_cbfig, use_container_width=True)
    plt.close(_cbfig)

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
            row = q(f"SELECT cell_id, lat, lon, cnt, n_vehicles, avg_speed "
                    f"FROM live_cells WHERE cell_id={sel!r} "
                    f"AND ts=(SELECT MAX(ts) FROM live_cells WHERE cell_id={sel!r})")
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
        tooltip={"html": "<b>{cell_id}</b><br/>events: {cnt}<br/>"
                          "vehicles: {n_vehicles}"},
    ), use_container_width=True)

    with st.expander("Top-15 busiest cells (current window)"):
        st.dataframe(
            cells[["cell_id", "cnt", "n_vehicles", "avg_speed"]].head(15),
            hide_index=True, use_container_width=True)


render()
