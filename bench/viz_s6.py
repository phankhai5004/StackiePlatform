"""S6 watermark sweep viz — pulls spark+ss+ε=0.01 rows with notes containing 'watermark_s='."""
import re
import sys
import collections
from pathlib import Path
from statistics import mean, stdev

import matplotlib.pyplot as plt
import pymysql

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "thesis_report" / "graphics" / "Evaluation"
FIG.mkdir(parents=True, exist_ok=True)
plt.rcParams.update({"font.size": 10, "axes.titlesize": 11,
                     "pdf.fonttype": 42, "savefig.dpi": 150,
                     "savefig.bbox": "tight"})

# query: pull bench_results rows with watermark_s in notes
conn = pymysql.connect(host="stackie1", port=9030,
                       user="root", password="Stackie@DATN253",
                       database="ufms")
cur = conn.cursor()
cur.execute("""
    SELECT run_id, engine, algo, epsilon, k,
           precision_at_k, recall_at_k, are,
           e2e_p50_ms, e2e_p95_ms, e2e_p99_ms,
           notes, ts_start
    FROM bench_results
    WHERE engine='spark' AND algo='ss' AND epsilon=0.01
      AND notes LIKE '%watermark_s=%'
""")
rows = []
cols = [d[0] for d in cur.description]
for r in cur.fetchall():
    d = dict(zip(cols, r))
    m = re.search(r"watermark_s=(\d+)", d["notes"] or "")
    if m:
        d["wm"] = int(m.group(1))
        rows.append(d)
conn.close()

if not rows:
    print("No S6 rows yet. Exiting.")
    sys.exit(0)

buckets = collections.defaultdict(list)
for r in rows:
    if r["precision_at_k"] is None:
        continue
    buckets[r["wm"]].append(r)

if not buckets:
    print("No S6 rows with valid P@K yet.")
    sys.exit(0)

wms = sorted(buckets)
print(f"S6 watermarks captured: {wms}")
for w in wms:
    rs = buckets[w]
    print(f"  wm={w}s n={len(rs)} P@K={mean(r['precision_at_k'] for r in rs):.3f} "
          f"p99={mean(r['e2e_p99_ms'] for r in rs)/1000:.1f}s")


def stats(rs, k):
    vs = [float(r[k]) for r in rs if r[k] is not None]
    if not vs:
        return float("nan"), 0
    return mean(vs), (stdev(vs) if len(vs) > 1 else 0)


pk_mean = [stats(buckets[w], "precision_at_k")[0] for w in wms]
pk_std  = [stats(buckets[w], "precision_at_k")[1] for w in wms]
rc_mean = [stats(buckets[w], "recall_at_k")[0]    for w in wms]
rc_std  = [stats(buckets[w], "recall_at_k")[1]    for w in wms]
p99_mean_raw = [stats(buckets[w], "e2e_p99_ms")[0] / 1000 for w in wms]
p99_std      = [stats(buckets[w], "e2e_p99_ms")[1] / 1000 for w in wms]
# Subtract baseline (wm=0) to expose watermark-induced added latency only;
# historical-replay event_t/system_t mismatch contributes a constant offset.
_baseline = p99_mean_raw[0]
p99_mean = [(v - _baseline) for v in p99_mean_raw]

fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.5))
axes[0].errorbar(wms, pk_mean, yerr=pk_std, marker="o", lw=2,
                 capsize=4, color="#4CAF50", label="Precision@10")
axes[0].errorbar(wms, rc_mean, yerr=rc_std, marker="s", lw=2,
                 capsize=4, color="#1f77b4", label="Recall@10")
axes[0].set_xlabel("Watermark slack $\\Delta W$ (seconds)")
axes[0].set_ylabel("Score")
axes[0].set_title("(a) S6 — Accuracy vs watermark slack")
axes[0].set_ylim(0, 1.05)
axes[0].grid(alpha=0.3)
axes[0].legend(loc="lower right")

axes[1].errorbar(wms, p99_mean, yerr=p99_std, marker="^", lw=2,
                 capsize=4, color="#E25822")
axes[1].set_xlabel("Watermark slack $\\Delta W$ (seconds)")
axes[1].set_ylabel("Added p99 latency vs $\\Delta W{=}0$ (s)")
axes[1].set_title("(b) S6 — Added latency vs watermark slack")
axes[1].grid(alpha=0.3)
for x, y in zip(wms, p99_mean):
    axes[1].annotate(f"+{y:.0f}s", (x, y), textcoords="offset points",
                     xytext=(0, 8), ha="center", fontsize=8)

plt.tight_layout()
plt.savefig(FIG / "eval_watermark_sweep.pdf")
plt.savefig(FIG / "eval_watermark_sweep.png", dpi=110)
plt.close()
print("Saved eval_watermark_sweep.pdf")

# emit table data for LaTeX
print("\nWatermark | P@10 | Recall@10 | p99 (s)")
for w in wms:
    pk, pks = stats(buckets[w], "precision_at_k")
    rc, rcs = stats(buckets[w], "recall_at_k")
    p99, p99s = stats(buckets[w], "e2e_p99_ms")
    print(f"{w}s | {pk:.3f}±{pks:.3f} | {rc:.3f}±{rcs:.3f} | {p99/1000:.1f}±{p99s/1000:.1f}")
