#!/usr/bin/env python3
from pathlib import Path
"""state_mb validation figure for the thesis.

state_mb (sketch state size) is recorded only for the Python baseline — the
Spark/Flink engines keep sketch state inside the engine and don't expose it to
the harness (all NULL). So memory is shown on the Python baseline, where the
sketch structure is the same algorithm regardless of engine.

Two panels:
  (a) state_mb vs ε for SpaceSaving (ss) — the ε-sweep. SpaceSaving state is
      O(1/ε) counters but capped by the number of distinct H3 cells in the
      slice, so it plateaus rather than exploding — itself a finding.
  (b) state_mb per algo at ε=0.01 — the constant-factor comparison Big-O hides:
      CountMin (cms) carries a fixed w×d table → ~20x the others.
"""
import pymysql, numpy as np
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

CONN = dict(host="stackie1", port=9030, user="root",
            password="Stackie@DATN253", database="ufms")

def q(sql):
    c = pymysql.connect(**CONN); cur = c.cursor()
    cur.execute(sql); rows = cur.fetchall(); c.close()
    return rows

# Drop truncated/failed runs (state never built → state_mb < 1 MB) so the
# python_cms throughput-limited partials don't drag the medians.
FLT = "engine='python' AND state_mb IS NOT NULL AND state_mb >= 1.0"

# (a) ss across epsilon — median + IQR
eps_rows = q(f"SELECT epsilon, state_mb FROM bench_results WHERE {FLT} AND algo='ss'")
eps_map = {}
for e, s in eps_rows:
    eps_map.setdefault(float(e), []).append(float(s))
eps = sorted(eps_map)
med = [np.median(eps_map[e]) for e in eps]
lo  = [np.percentile(eps_map[e], 25) for e in eps]
hi  = [np.percentile(eps_map[e], 75) for e in eps]

# (b) per algo at eps=0.01 — median
algo_rows = q(f"SELECT algo, state_mb FROM bench_results WHERE {FLT} AND epsilon=0.01")
algo_map = {}
for a, s in algo_rows:
    algo_map.setdefault(a, []).append(float(s))
order = [a for a in ["exact", "ss", "mg", "lc", "cms"] if a in algo_map]
algo_med = [np.median(algo_map[a]) for a in order]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.2))

# panel (a)
ax1.errorbar(eps, med,
             yerr=[np.subtract(med, lo), np.subtract(hi, med)],
             marker="o", capsize=4, color="#1f77b4")
ax1.set_xscale("log")
ax1.set_xlabel("ε (epsilon)")
ax1.set_ylabel("sketch state (MB)")
ax1.set_title("(a) SpaceSaving state vs ε  (Python baseline)")
ax1.grid(True, which="both", alpha=0.3)

# panel (b) — log y because cms dwarfs the rest
colors = ["#999999" if a != "cms" else "#d62728" for a in order]
bars = ax2.bar(order, algo_med, color=colors)
ax2.set_yscale("log")
ax2.set_ylabel("sketch state (MB, log)")
ax2.set_title("(b) state per algo at ε=0.01  (Python baseline)")
ax2.grid(True, axis="y", which="both", alpha=0.3)
for b, v in zip(bars, algo_med):
    ax2.text(b.get_x() + b.get_width()/2, v, f"{v:.1f}",
             ha="center", va="bottom", fontsize=9)

fig.suptitle("Sketch memory footprint (state_mb) — empirical validation of the O(1/ε) bound",
             fontsize=12)
fig.tight_layout(rect=[0, 0, 1, 0.95])
out = str(Path(__file__).resolve().parents[1] / "figures" / "state_mb_validation.png")
Path(out).parent.mkdir(parents=True, exist_ok=True)
fig.savefig(out, dpi=150)
print("wrote", out)
print("panel (a) ss vs ε (median MB):", dict(zip(eps, [round(m,2) for m in med])))
print("panel (b) per-algo @ε0.01 (median MB):", dict(zip(order, [round(m,2) for m in algo_med])))
