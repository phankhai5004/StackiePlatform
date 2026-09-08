#!/usr/bin/env python3
"""Render .drawio (mxGraph XML) files to PNG without the drawio GUI.

Generic best-effort renderer: handles rounded/plain rects, rhombus, cylinder,
text-only nodes, and edges (with/without arrowheads, dashed). One PNG per
<diagram> page. Output: docs/figures/<file>[__<page>].png

Usage:  uv run python docs/render_drawio.py docs/a.drawio docs/b.drawio ...
        (no args = render the four known decks)
"""
import html
import os
import re
import sys
import textwrap
import xml.etree.ElementTree as ET

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, Rectangle, Polygon, Ellipse, FancyArrowPatch

SCALE = 0.01          # drawio units -> inches
DPI = 200


def parse_style(style):
    d, flags = {}, set()
    for tok in (style or "").split(";"):
        tok = tok.strip()
        if not tok:
            continue
        if "=" in tok:
            k, v = tok.split("=", 1)
            d[k] = v
        else:
            flags.add(tok)
    return d, flags


def clean_text(val):
    if not val:
        return ""
    val = val.replace("<br>", "\n").replace("<br/>", "\n").replace("&#xa;", "\n").replace("&#10;", "\n")
    val = re.sub(r"<[^>]+>", "", val)          # strip remaining html tags
    val = html.unescape(val)
    return val


def col(v, default):
    if v is None:
        return default
    if v.lower() == "none":
        return "none"
    return v


def wrap_text(text, box_w, fontsize):
    # crude char-per-line estimate from box width and font size
    approx_char_w = fontsize * 0.62          # points
    box_w_pt = box_w * 72 * SCALE
    n = max(4, int(box_w_pt / approx_char_w))
    out = []
    for line in text.split("\n"):
        out.extend(textwrap.wrap(line, width=n) or [""])
    return "\n".join(out)


def border_point(rect, toward):
    """Point on rect border on the ray from rect center toward `toward`."""
    x, y, w, h = rect
    cx, cy = x + w / 2, y + h / 2
    dx, dy = toward[0] - cx, toward[1] - cy
    if dx == 0 and dy == 0:
        return cx, cy
    sx = (w / 2) / abs(dx) if dx else float("inf")
    sy = (h / 2) / abs(dy) if dy else float("inf")
    s = min(sx, sy)
    return cx + dx * s, cy + dy * s


def render_diagram(diag, out_path):
    model = diag.find("mxGraphModel")
    if model is None:
        # some files wrap content; try direct
        model = diag
    root = model.find("root")
    cells = root.findall("mxCell")

    geom = {}            # id -> (x,y,w,h)
    verts, edges = [], []
    for c in cells:
        g = c.find("mxGeometry")
        cid = c.get("id")
        if c.get("vertex") == "1" and g is not None:
            try:
                x, y, w, h = (float(g.get("x", 0)), float(g.get("y", 0)),
                              float(g.get("width", 80)), float(g.get("height", 40)))
            except (TypeError, ValueError):
                continue
            geom[cid] = (x, y, w, h)
            verts.append(c)
        elif c.get("edge") == "1":
            edges.append(c)

    if not geom:
        return False

    xs = [g[0] for g in geom.values()] + [g[0] + g[2] for g in geom.values()]
    ys = [g[1] for g in geom.values()] + [g[1] + g[3] for g in geom.values()]
    minx, maxx, miny, maxy = min(xs), max(xs), min(ys), max(ys)
    pad = 20
    minx -= pad; miny -= pad; maxx += pad; maxy += pad
    W, H = maxx - minx, maxy - miny

    fig = plt.figure(figsize=(max(4, W * SCALE), max(3, H * SCALE)), dpi=DPI)
    ax = fig.add_axes([0, 0, 1, 1])
    ax.set_xlim(minx, maxx)
    ax.set_ylim(maxy, miny)        # invert Y (drawio origin top-left, y down)
    ax.axis("off")

    # --- vertices ---
    for c in verts:
        x, y, w, h = geom[c.get("id")]
        d, flags = parse_style(c.get("style", ""))
        style = c.get("style", "") or ""
        fill = col(d.get("fillColor"), "#ffffff")
        stroke = col(d.get("strokeColor"), "#000000")
        text_only = style.startswith("text;") or fill == "none" and "rounded" not in d and "rhombus" not in style
        alpha = float(d.get("opacity", 100)) / 100.0
        fontsize = float(d.get("fontSize", 12)) * 0.72

        if "rhombus" in style:
            cx, cy = x + w / 2, y + h / 2
            pts = [(cx, y), (x + w, cy), (cx, y + h), (x, cy)]
            ax.add_patch(Polygon(pts, closed=True, facecolor=fill, edgecolor=stroke,
                                 linewidth=1.2, alpha=alpha))
        elif "cylinder" in style:
            er = h * 0.12
            ax.add_patch(Rectangle((x, y + er), w, h - 2 * er, facecolor=fill,
                                   edgecolor=stroke, linewidth=1.2, alpha=alpha))
            ax.add_patch(Ellipse((x + w / 2, y + h - er), w, 2 * er, facecolor=fill,
                                 edgecolor=stroke, linewidth=1.2, alpha=alpha))
            ax.add_patch(Ellipse((x + w / 2, y + er), w, 2 * er, facecolor=fill,
                                 edgecolor=stroke, linewidth=1.2, alpha=alpha))
        elif text_only:
            pass
        elif "rounded=1" in style:
            ax.add_patch(FancyBboxPatch((x + 6, y + 6), w - 12, h - 12,
                         boxstyle="round,pad=6,rounding_size=10",
                         facecolor=fill, edgecolor=stroke, linewidth=1.2, alpha=alpha))
        else:
            ax.add_patch(Rectangle((x, y), w, h, facecolor=fill, edgecolor=stroke,
                                   linewidth=1.2, alpha=alpha))

        txt = clean_text(c.get("value", ""))
        if txt:
            valign = d.get("verticalAlign", "middle")
            halign = d.get("align", "center")
            va = {"top": "top", "middle": "center", "bottom": "bottom"}.get(valign, "center")
            ha = {"left": "left", "center": "center", "right": "right"}.get(halign, "center")
            tx = x + 8 if ha == "left" else (x + w - 8 if ha == "right" else x + w / 2)
            ty = y + 8 if va == "top" else (y + h - 8 if va == "bottom" else y + h / 2)
            bold = d.get("fontStyle") in ("1", "3")
            ax.text(tx, ty, wrap_text(txt, w, fontsize), ha=ha, va=va,
                    fontsize=fontsize, color=d.get("fontColor", "#222222"),
                    fontweight="bold" if bold else "normal",
                    wrap=False, zorder=5)

    # --- edges ---
    for c in edges:
        d, flags = parse_style(c.get("style", ""))
        s, t = c.get("source"), c.get("target")
        if s not in geom or t not in geom:
            continue
        rs, rt = geom[s], geom[t]
        cs = (rs[0] + rs[2] / 2, rs[1] + rs[3] / 2)
        ct = (rt[0] + rt[2] / 2, rt[1] + rt[3] / 2)
        p0 = border_point(rs, ct)
        p1 = border_point(rt, cs)
        stroke = col(d.get("strokeColor"), "#333333")
        head = "-" if d.get("endArrow") == "none" else "-|>"
        ls = (0, (4, 3)) if d.get("dashed") == "1" else "-"
        ax.add_patch(FancyArrowPatch(p0, p1, arrowstyle=head, mutation_scale=12,
                     color=stroke, lw=1.3, linestyle=ls, shrinkA=0, shrinkB=0, zorder=3))
        lbl = clean_text(c.get("value", ""))
        if lbl:
            mx, my = (p0[0] + p1[0]) / 2, (p0[1] + p1[1]) / 2
            ax.text(mx, my, lbl, fontsize=7, color=stroke, ha="center", va="center",
                    bbox=dict(boxstyle="round,pad=0.15", fc="white", ec="none", alpha=0.85),
                    zorder=6)

    fig.savefig(out_path, dpi=DPI, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    return True


def slug(s):
    return re.sub(r"[^a-zA-Z0-9]+", "_", s).strip("_").lower()


def render_file(path, outdir):
    tree = ET.parse(path)
    mxfile = tree.getroot()
    diagrams = mxfile.findall("diagram")
    base = os.path.splitext(os.path.basename(path))[0]
    made = []
    multi = len(diagrams) > 1
    for i, diag in enumerate(diagrams):
        name = diag.get("name") or f"page{i}"
        out = os.path.join(outdir, f"{base}__{slug(name)}.png" if multi else f"{base}.png")
        if render_diagram(diag, out):
            made.append(out)
    return made


def main():
    here = os.path.dirname(os.path.abspath(__file__))
    args = sys.argv[1:] or [
        os.path.join(here, f) for f in
        ("infra_architecture.drawio", "pipeline_flow.drawio",
         "benchmark_sweep.drawio", "topk_algorithms.drawio")
    ]
    outdir = os.path.join(here, "figures")
    os.makedirs(outdir, exist_ok=True)
    for p in args:
        for out in render_file(p, outdir):
            print("wrote", os.path.relpath(out, here))


if __name__ == "__main__":
    main()
