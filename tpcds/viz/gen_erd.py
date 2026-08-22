#!/usr/bin/env python3
"""TPC-DS entity-relationship figures (one per sales channel) as .drawio XML.

Reads tpcds/ddl/doris/schema.sql as the single source of truth and writes
thesis_report/graphics/OLAP/tpcds_erd_{store,catalog,web}.drawio.

The Doris DDL declares no FOREIGN KEY (facts are DUPLICATE KEY), so the
relationships are recovered from the TPC-DS surrogate-key naming convention:

  * PK  = the columns marked NOT NULL (reproduces the spec PKs exactly,
          composites included: store_sales -> ss_item_sk, ss_ticket_number).
  * FK  = a _sk column whose suffix names the dimension it points at
          (ss_sold_date_sk -> date_dim, cs_bill_cdemo_sk -> customer_demographics).
          Longest suffix wins; the table's own PK and self-edges are skipped.

Only key columns are drawn; measures and attributes collapse into a
"+ N more columns" footer row, which is what keeps the boxes legible at the
thesis figure budget (on-page pt = fontSize * 455 / CANVAS_W).

  uv run python tpcds/viz/gen_erd.py [--out-dir DIR] [--stats]
"""
import argparse
import html
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent.parent
DDL = ROOT / "tpcds" / "ddl" / "doris" / "schema.sql"
FIG_DIR = ROOT / "thesis_report" / "graphics" / "OLAP"

# --- FK inference: column suffix -> referenced table. Longest suffix first. ---
FK_SUFFIX = [
    ("_income_band_sk", "income_band"),
    ("_call_center_sk", "call_center"),
    ("_catalog_page_sk", "catalog_page"),
    ("_ship_mode_sk", "ship_mode"),
    ("_warehouse_sk", "warehouse"),
    ("_web_page_sk", "web_page"),
    ("_web_site_sk", "web_site"),
    ("_date_sk", "date_dim"),
    ("_time_sk", "time_dim"),
    ("_item_sk", "item"),
    ("_customer_sk", "customer"),
    ("_cdemo_sk", "customer_demographics"),
    ("_hdemo_sk", "household_demographics"),
    ("_addr_sk", "customer_address"),
    ("_store_sk", "store"),
    ("_promo_sk", "promotion"),
    ("_reason_sk", "reason"),
]

FACTS = ("store_sales", "store_returns", "catalog_sales", "catalog_returns",
         "web_sales", "web_returns", "inventory")

# figure -> (fact tables in centre column, extra note)
CHANNELS = {
    "store": ["store_sales", "store_returns", "inventory"],
    "catalog": ["catalog_sales", "catalog_returns"],
    "web": ["web_sales", "web_returns"],
}

# --- geometry (drawio units). CANVAS_W drives on-page text size, keep it small. ---
CANVAS_W = 900
DIM_W, FACT_W = 200, 200
ROW_H, HEADER_H, PAD_B = 20, 26, 8
COL_GAP_V = 22          # vertical gap between boxes in a side column
FACT_GAP_V = 34
MARGIN = 10

FS_HEADER, FS_ROW = 14, 13

S_FACT = ("swimlane;html=1;whiteSpace=wrap;startSize=%d;fillColor=#dae8fc;"
          "strokeColor=#6c8ebf;fontStyle=1;fontSize=%d;align=center;"
          "verticalAlign=middle;swimlaneFillColor=#ffffff;" % (HEADER_H, FS_HEADER))
S_SNAPSHOT = S_FACT + "dashed=1;dashPattern=6 4;"
S_DIM = ("swimlane;html=1;whiteSpace=wrap;startSize=%d;fillColor=#f5f5f5;"
         "strokeColor=#999999;fontStyle=1;fontSize=%d;align=center;"
         "verticalAlign=middle;swimlaneFillColor=#ffffff;" % (HEADER_H, FS_HEADER))
S_ROW = ("text;html=1;strokeColor=none;fillColor=none;align=left;"
         "verticalAlign=middle;spacingLeft=6;fontSize=%d;" % FS_ROW)
S_ROW_KEY = S_ROW + "fontStyle=1;"
S_ROW_MUTED = S_ROW + "fontColor=#777777;fontStyle=2;"
# crow's foot: many at the referencing (fact) end, one at the dimension end
S_EDGE = ("edgeStyle=orthogonalEdgeStyle;html=1;rounded=0;jettySize=12;"
          "strokeColor=#6c8ebf;startArrow=ERmany;startFill=0;endArrow=ERone;"
          "endFill=0;exitPerimeter=1;entryPerimeter=1;")


# ---------------------------------------------------------------- parsing ---
def parse_ddl(path):
    """-> {table: {"cols": [name], "pk": [name], "fk": [(col, target)]}}"""
    sql = path.read_text()
    tables = {}
    for name, body in re.findall(
            r"CREATE TABLE IF NOT EXISTS (\w+) \((.*?)\n\)", sql, re.S):
        cols = re.findall(r"(\w+)\s+(?:BIGINT|INT|VARCHAR\(\d+\)|"
                          r"DECIMAL\(\d+,\d+\)|DATE|CHAR\(\d+\))", body)
        pk = re.findall(r"(\w+)\s+(?:BIGINT|INT|VARCHAR\(\d+\)|"
                        r"DECIMAL\(\d+,\d+\)|DATE|CHAR\(\d+\))\s+NOT NULL", body)
        tables[name] = {"cols": cols, "pk": pk, "fk": []}

    for name, t in tables.items():
        own_pk_sk = [c for c in t["pk"] if c.endswith("_sk")]
        for c in t["cols"]:
            if not c.endswith("_sk"):
                continue
            # a single-column surrogate PK is the identity of the table, not an FK
            if len(own_pk_sk) == 1 and c == own_pk_sk[0] and name not in FACTS:
                continue
            for suf, tgt in FK_SUFFIX:
                if c.endswith(suf):
                    if tgt != name and tgt in tables:
                        t["fk"].append((c, tgt))
                    break
    return tables


def key_rows(t):
    """Ordered key columns of a table: PKs first, then the remaining FKs."""
    fk_of = dict(t["fk"])
    rows, seen = [], set()
    for c in t["pk"]:
        rows.append((c, "PK/FK" if c in fk_of else "PK"))
        seen.add(c)
    for c, _ in t["fk"]:
        if c not in seen:
            rows.append((c, "FK"))
            seen.add(c)
    return rows


def box_height(n_rows):
    return HEADER_H + (n_rows + 1) * ROW_H + PAD_B      # +1 = the footer row


# ----------------------------------------------------------------- layout ---
def channel_tables(tables, facts):
    """Dimensions reachable from the given facts, ordered by how often joined."""
    dims, deg = [], {}
    for f in facts:
        for _, tgt in tables[f]["fk"]:
            deg[tgt] = deg.get(tgt, 0) + 1
            if tgt not in dims:
                dims.append(tgt)
    dims.sort(key=lambda d: (-deg[d], d))
    return dims, deg


def place(tables, facts, dims):
    """Centre column of facts, dimensions balanced down the two side columns."""
    geo = {}
    cx = (CANVAS_W - FACT_W) // 2
    y = MARGIN
    for f in facts:
        h = box_height(len(key_rows(tables[f])))
        geo[f] = (cx, y, FACT_W, h)
        y += h + FACT_GAP_V
    centre_bottom = y - FACT_GAP_V

    cols = [(MARGIN, MARGIN), (CANVAS_W - DIM_W - MARGIN, MARGIN)]   # (x, next_y)
    for i, d in enumerate(dims):
        h = box_height(len(key_rows(tables[d])))
        side = 0 if cols[0][1] <= cols[1][1] else 1
        x, ny = cols[side]
        geo[d] = (x, ny, DIM_W, h)
        cols[side] = (x, ny + h + COL_GAP_V)

    bottom = max(centre_bottom, cols[0][1] - COL_GAP_V, cols[1][1] - COL_GAP_V)
    return geo, bottom + MARGIN


def ports(tables, facts, geo):
    """Pin every edge end to a perimeter slot.

    Each edge leaves the fact on the side that faces its dimension and enters
    the dimension on the side that faces the fact, so no segment can cut back
    across either box. Slots on a side are spread in the order of the far
    endpoint's centre-y, which keeps the fan from crossing itself; the vertical
    runs then all fall in the empty gutter between the columns.
    """
    def cy(name):
        _, y, _, h = geo[name]
        return y + h / 2

    raw = []                            # i -> (fact, dim, fact_is_left_of_dim)
    for f in facts:
        for _, tgt in tables[f]["fk"]:
            if tgt in geo:
                raw.append((f, tgt, geo[f][0] < geo[tgt][0]))

    def slots(n):
        return [0.10 + 0.80 * (i + 0.5) / n for i in range(n)]

    # keyed by edge index, so two role FKs to the same dimension stay distinct
    exit_of, entry_of = {}, {}
    for name in {e[0] for e in raw}:            # exits, per fact per side
        for right in (True, False):
            grp = sorted((i for i, e in enumerate(raw)
                          if e[0] == name and e[2] is right),
                         key=lambda i: (cy(raw[i][1]), i))
            for i, s in zip(grp, slots(len(grp))):
                exit_of[i] = (1 if right else 0, s)
    for name in {e[1] for e in raw}:            # entries, per dimension per side
        for right in (True, False):
            grp = sorted((i for i, e in enumerate(raw)
                          if e[1] == name and e[2] is not right),
                         key=lambda i: (cy(raw[i][0]), i))
            for i, s in zip(grp, slots(len(grp))):
                entry_of[i] = (1 if right else 0, s)

    return [(raw[i][0], raw[i][1], *exit_of[i], *entry_of[i])
            for i in range(len(raw))]


# ------------------------------------------------------------------- XML ---
def esc(s):
    return html.escape(str(s), quote=True)


def entity_xml(tid, name, t, x, y, w, h, style):
    out = [f'        <mxCell id="{tid}" value="{esc(name)}" style="{style}" '
           f'vertex="1" parent="1">',
           f'          <mxGeometry x="{x}" y="{y}" width="{w}" height="{h}" as="geometry" />',
           '        </mxCell>']
    rows = key_rows(t)
    for i, (col, kind) in enumerate(rows):
        label = f"{kind} {col}"
        st = S_ROW_KEY if kind.startswith("PK") else S_ROW
        out += [f'        <mxCell id="{tid}_r{i}" value="{esc(label)}" style="{st}" '
                f'vertex="1" parent="{tid}">',
                f'          <mxGeometry x="0" y="{HEADER_H + i * ROW_H}" '
                f'width="{w}" height="{ROW_H}" as="geometry" />',
                '        </mxCell>']
    rest = len(t["cols"]) - len(rows)
    more = "+ %d more column%s" % (rest, "" if rest == 1 else "s")
    out += [f'        <mxCell id="{tid}_more" value="{esc(more)}" '
            f'style="{S_ROW_MUTED}" vertex="1" parent="{tid}">',
            f'          <mxGeometry x="0" y="{HEADER_H + len(rows) * ROW_H}" '
            f'width="{w}" height="{ROW_H}" as="geometry" />',
            '        </mxCell>']
    return out


def build(tables, figname, facts):
    dims, deg = channel_tables(tables, facts)
    geo, height = place(tables, facts, dims)

    body = []
    for name in facts + dims:
        x, y, w, h = geo[name]
        style = S_DIM
        if name in FACTS:
            style = S_SNAPSHOT if name == "inventory" else S_FACT
        body += entity_xml(f"n_{name}", name, tables[name], x, y, w, h, style)

    for j, (f, tgt, ex, ey, nx, ny) in enumerate(ports(tables, facts, geo)):
        style = (f"{S_EDGE}exitX={ex};exitY={ey:.3f};exitDx=0;exitDy=0;"
                 f"entryX={nx};entryY={ny:.3f};entryDx=0;entryDy=0;")
        body += [f'        <mxCell id="e{j}" style="{style}" edge="1" '
                 f'parent="1" source="n_{f}" target="n_{tgt}">',
                 '          <mxGeometry relative="1" as="geometry" />',
                 '        </mxCell>']
    n_edges = j + 1

    xml = ['<mxfile host="gen_erd.py">',
           f'  <diagram name="{esc(figname)}">',
           f'    <mxGraphModel dx="800" dy="600" grid="0" gridSize="10" guides="1" '
           f'tooltips="1" connect="1" arrows="1" fold="1" page="1" pageScale="1" '
           f'pageWidth="{CANVAS_W}" pageHeight="{height}" math="0" shadow="0">',
           '      <root>',
           '        <mxCell id="0" />',
           '        <mxCell id="1" parent="0" />'] + body + [
           '      </root>',
           '    </mxGraphModel>',
           '  </diagram>',
           '</mxfile>', '']
    return "\n".join(xml), len(facts) + len(dims), n_edges, height


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out-dir", default=str(FIG_DIR))
    ap.add_argument("--stats", action="store_true",
                    help="also print whole-schema totals")
    args = ap.parse_args()

    tables = parse_ddl(DDL)
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    if args.stats:
        edges = {(n, tgt) for n, t in tables.items() for _, tgt in t["fk"]}
        fkcols = sum(len(t["fk"]) for t in tables.values())
        print(f"schema: {len(tables)} tables, {len(edges)} distinct FK edges, "
              f"{fkcols} FK columns", file=sys.stderr)

    for figname, facts in CHANNELS.items():
        xml, n_nodes, n_edges, h = build(tables, figname, facts)
        path = out_dir / f"tpcds_erd_{figname}.drawio"
        path.write_text(xml)
        print(f"wrote {path.relative_to(ROOT)} "
              f"({n_nodes} entities, {n_edges} edges, canvas {CANVAS_W}x{h}, "
              f"rows at {FS_ROW * 455 / CANVAS_W:.1f} pt on page)", file=sys.stderr)


if __name__ == "__main__":
    main()
