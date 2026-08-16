#!/usr/bin/env python3
"""Bus-domain analysis: hot cells -> routes -> stops, with map figures + Doris
tables for Grafana.

Produces:
  Doris tables (DB ufms):
    hot_cells   - top busiest H3 res-8 cells (cell_id, lat, lon, total_cnt, n_windows)
    bus_routes  - 353 HCMC OSM routes (route_id, ref, name, operator, wkt)
    route_traffic - per-route busy score (route near hot cells)
    bus_stops   - detected stop candidates (speed~0 clusters), busiest first
  Static figures (figures/Domain/):
    domain_hotcells_routes.png  - hot-cell heatmap over the route network
    domain_top_routes.png       - busiest routes highlighted
    domain_bus_stops.png        - detected stops over routes
"""
import os
import warnings; warnings.filterwarnings("ignore")
from pathlib import Path
import h3, numpy as np, pandas as pd, geopandas as gpd, pymysql
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.collections import LineCollection
from shapely.geometry import Point

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "figures" / "Domain"; FIG.mkdir(parents=True, exist_ok=True)
# The 4 MB route geometry is not duplicated into this tree; fall back to the copy
# in the parent repo, or point GPKG_PATH at it.
GPKG = Path(os.environ.get("GPKG_PATH", "")) if os.environ.get("GPKG_PATH") else next(
    (p for p in (ROOT / "hcmc_bus_routes.gpkg", ROOT.parent / "hcmc_bus_routes.gpkg")
     if p.exists()), ROOT / "hcmc_bus_routes.gpkg")
CONN = dict(host="stackie1", port=9030, user="root", password="Stackie@DATN253", database="ufms")
# HCMC bounding box (drop national-scale GPS outliers)
LON0, LON1, LAT0, LAT1 = 106.30, 107.05, 10.35, 11.20

def doris(db="ufms"):
    return pymysql.connect(host="stackie1", port=9030, user="root",
                           password="Stackie@DATN253", database=db, charset="utf8mb4")

def read_sql(sql, db="ufms"):
    c = doris(db); df = pd.read_sql(sql, c); c.close(); return df

# ── 1. hot cells from topk_oracle (medium slice) ─────────────────────────────
print("[1] hot cells from topk_oracle ...")
hc = read_sql("""
    SELECT cell_id, SUM(exact_cnt) total_cnt, COUNT(DISTINCT window_end) n_windows
    FROM topk_oracle WHERE slice='medium'
    GROUP BY cell_id ORDER BY total_cnt DESC LIMIT 300
""")
ll = hc["cell_id"].map(lambda c: h3.cell_to_latlng(c))
hc["lat"] = ll.map(lambda t: t[0]); hc["lon"] = ll.map(lambda t: t[1])
hc = hc[(hc.lon.between(LON0, LON1)) & (hc.lat.between(LAT0, LAT1))].reset_index(drop=True)
print(f"    {len(hc)} hot cells in HCMC bbox; top count {hc.total_cnt.max()}")

# ── 2. routes from gpkg ──────────────────────────────────────────────────────
print("[2] routes from gpkg ...")
routes = gpd.read_file(GPKG, layer="hcmc_bus_routes").to_crs(4326)
routes["route_id"] = range(1, len(routes) + 1)
# metric CRS (UTM 48N) for distance ops
routes_m = routes.to_crs(32648)

# ── 3. route traffic: nearest route to each hot cell (within 150 m) ──────────
print("[3] spatial join hot cells -> nearest route ...")
hc_gdf = gpd.GeoDataFrame(hc, geometry=[Point(xy) for xy in zip(hc.lon, hc.lat)], crs=4326).to_crs(32648)
joined = gpd.sjoin_nearest(hc_gdf, routes_m[["route_id", "ref", "name", "geometry"]],
                           how="left", max_distance=150, distance_col="dist_m")
route_traffic = (joined.dropna(subset=["route_id"])
                 .groupby(["route_id", "ref", "name"])
                 .agg(busy_score=("total_cnt", "sum"), hot_cells=("cell_id", "nunique"))
                 .reset_index().sort_values("busy_score", ascending=False))
print(f"    {len(route_traffic)} routes touched by hot cells; busiest: "
      f"{route_traffic.iloc[0]['ref']} {route_traffic.iloc[0]['name'][:30]}")

# ── 4. stop detection: speed~0 clusters (H3 res-10) on a busy day ────────────
print("[4] stop detection from gps_raw (speed<=1, HCMC) ...")
raw = read_sql(f"""
    SELECT x lon, y lat FROM gps_raw
    WHERE event_date='2025-06-20' AND speed<=1
      AND x BETWEEN {LON0} AND {LON1} AND y BETWEEN {LAT0} AND {LAT1}
    LIMIT 2000000
""", db="stackie")
raw["cell10"] = [h3.latlng_to_cell(la, lo, 10) for la, lo in zip(raw.lat, raw.lon)]
stops = (raw.groupby("cell10").size().reset_index(name="stationary_pts")
         .sort_values("stationary_pts", ascending=False).head(150).reset_index(drop=True))
sll = stops["cell10"].map(lambda c: h3.cell_to_latlng(c))
stops["lat"] = sll.map(lambda t: t[0]); stops["lon"] = sll.map(lambda t: t[1])
print(f"    {len(stops)} stop candidates; busiest dwell pts {stops.stationary_pts.max()}")

# ── 5. write Doris tables (for Grafana) ──────────────────────────────────────
print("[5] write Doris tables ...")
c = doris(); cur = c.cursor()
def recreate(name, ddl, rows, cols):
    cur.execute(f"DROP TABLE IF EXISTS {name}")
    cur.execute(ddl)
    if rows:
        ph = ",".join(["%s"] * len(cols))
        cur.execute(f"INSERT INTO {name} ({','.join(cols)}) VALUES " +
                    ",".join(cur.mogrify(f"({ph})", r) for r in rows))
    c.commit()

recreate("hot_cells",
    "CREATE TABLE hot_cells(cell_id VARCHAR(24), lat DOUBLE, lon DOUBLE, total_cnt BIGINT, n_windows INT) "
    "DISTRIBUTED BY HASH(cell_id) BUCKETS 1 PROPERTIES('replication_num'='1')",
    list(hc[["cell_id","lat","lon","total_cnt","n_windows"]].itertuples(index=False, name=None)),
    ["cell_id","lat","lon","total_cnt","n_windows"])

recreate("route_traffic",
    "CREATE TABLE route_traffic(route_id INT, ref VARCHAR(64), name VARCHAR(512), busy_score BIGINT, hot_cells INT) "
    "DISTRIBUTED BY HASH(route_id) BUCKETS 1 PROPERTIES('replication_num'='1')",
    [(int(r.route_id), str(r.ref or '')[:31], str(r.name or '')[:170], int(r.busy_score), int(r.hot_cells))
     for r in route_traffic.itertuples()],
    ["route_id","ref","name","busy_score","hot_cells"])

recreate("bus_stops",
    "CREATE TABLE bus_stops(cell10 VARCHAR(24), lat DOUBLE, lon DOUBLE, stationary_pts BIGINT) "
    "DISTRIBUTED BY HASH(cell10) BUCKETS 1 PROPERTIES('replication_num'='1')",
    list(stops[["cell10","lat","lon","stationary_pts"]].itertuples(index=False, name=None)),
    ["cell10","lat","lon","stationary_pts"])

# bus_routes: store sampled centroid + WKT for Grafana geomap
routes["wkt"] = routes.geometry.apply(lambda g: g.wkt[:60000])
routes["clat"] = routes.geometry.centroid.y; routes["clon"] = routes.geometry.centroid.x
recreate("bus_routes",
    "CREATE TABLE bus_routes(route_id INT, ref VARCHAR(64), name VARCHAR(512), operator VARCHAR(512), "
    "clat DOUBLE, clon DOUBLE, wkt TEXT) DISTRIBUTED BY HASH(route_id) BUCKETS 1 PROPERTIES('replication_num'='1')",
    [(int(r.route_id), str(r.ref or '')[:31], str(r['name'] or '')[:170], str(r.operator or '')[:170],
      float(r.clat), float(r.clon), str(r.wkt)) for _, r in routes.iterrows()],
    ["route_id","ref","name","operator","clat","clon","wkt"])
c.close()
print("    tables: hot_cells, route_traffic, bus_stops, bus_routes")

# ── 6. figures ───────────────────────────────────────────────────────────────
print("[6] figures ...")
def route_lines(gdf):
    segs = []
    for geom in gdf.geometry:
        for line in (geom.geoms if geom.geom_type == "MultiLineString" else [geom]):
            xs, ys = line.xy; segs.append(np.column_stack([xs, ys]))
    return segs

segs = route_lines(routes)
# Fig A: hot-cell heatmap over routes
fig, ax = plt.subplots(figsize=(7.5, 8))
ax.add_collection(LineCollection(segs, colors="#cccccc", linewidths=0.5, zorder=1))
sc = ax.scatter(hc.lon, hc.lat, c=hc.total_cnt, s=18 + 60*hc.total_cnt/hc.total_cnt.max(),
                cmap="hot_r", alpha=0.85, zorder=3, edgecolors="k", linewidths=0.2)
plt.colorbar(sc, ax=ax, label="cumulative GPS density (events)", shrink=0.6)
ax.set_xlim(LON0, LON1); ax.set_ylim(LAT0, LAT1); ax.set_aspect("equal")
ax.set_xlabel("Longitude"); ax.set_ylabel("Latitude")
ax.set_title("Top-K busiest H3 cells over the HCMC bus-route network")
fig.tight_layout(); fig.savefig(FIG/"domain_hotcells_routes.png", dpi=150); plt.close()

# Fig B: busiest routes highlighted
top_ids = set(route_traffic.head(10).route_id)
fig, ax = plt.subplots(figsize=(7.5, 8))
ax.add_collection(LineCollection(route_lines(routes[~routes.route_id.isin(top_ids)]),
                                 colors="#dddddd", linewidths=0.5, zorder=1))
ax.add_collection(LineCollection(route_lines(routes[routes.route_id.isin(top_ids)]),
                                 colors="#d62728", linewidths=2.2, zorder=2))
ax.set_xlim(LON0, LON1); ax.set_ylim(LAT0, LAT1); ax.set_aspect("equal")
ax.set_xlabel("Longitude"); ax.set_ylabel("Latitude")
ax.set_title("10 busiest bus routes (by hot-cell traffic)")
fig.tight_layout(); fig.savefig(FIG/"domain_top_routes.png", dpi=150); plt.close()

# Fig C: detected bus stops
fig, ax = plt.subplots(figsize=(7.5, 8))
ax.add_collection(LineCollection(segs, colors="#cccccc", linewidths=0.5, zorder=1))
ss = ax.scatter(stops.lon, stops.lat, c=stops.stationary_pts, s=20 + 80*stops.stationary_pts/stops.stationary_pts.max(),
                cmap="viridis", alpha=0.85, zorder=3, edgecolors="k", linewidths=0.2)
plt.colorbar(ss, ax=ax, label="stationary GPS points (dwell proxy)", shrink=0.6)
ax.set_xlim(LON0, LON1); ax.set_ylim(LAT0, LAT1); ax.set_aspect("equal")
ax.set_xlabel("Longitude"); ax.set_ylabel("Latitude")
ax.set_title("Detected bus-stop / dwell hotspots (speed $\\leq$ 1 km/h clusters)")
fig.tight_layout(); fig.savefig(FIG/"domain_bus_stops.png", dpi=150); plt.close()
print("    figures ->", FIG)

# ── summary for the LaTeX prose ──────────────────────────────────────────────
print("\n=== SUMMARY (for thesis prose) ===")
print("hot cells:", len(hc), "| top cell count:", int(hc.total_cnt.max()))
print("top 8 routes by busy_score:")
for r in route_traffic.head(8).itertuples():
    print(f"   {r.ref:>6}  score={int(r.busy_score):>7}  cells={int(r.hot_cells):>2}  {str(r.name)[:46]}")
print("top 6 stop hotspots (stationary pts):")
for r in stops.head(6).itertuples():
    print(f"   ({r.lat:.4f},{r.lon:.4f})  pts={int(r.stationary_pts)}")
