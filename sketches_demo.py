"""
Visualize Top-K heavy-hitter algorithms on a small synthetic stream.
Algorithms: Exact, Misra-Gries, Space-Saving, Count-Min Sketch, Lossy Counting
Run: uv run python sketches_demo.py
"""

import random
import math
import hashlib
import struct
import collections
import numpy as np
import matplotlib.pyplot as plt
import matplotlib.gridspec as gridspec

# ─── dataset ──────────────────────────────────────────────────────────────────

SEED = 42
N_EVENTS = 1_780_000   # thesis medium: 50 vehicles, 7 days
N_CELLS = 5_000        # ~HCM h3 resolution-8 cell count
K = 10                 # top-K we want
EPSILON = 0.1          # sketch error bound  →  k' = K/ε = 100 counters
K_PRIME = int(K / EPSILON)

rng = random.Random(SEED)

# Zipf-like distribution: cell-0 is hottest, cell-49 is coldest
weights = [1.0 / (i + 1) for i in range(N_CELLS)]
total_w = sum(weights)
probs = [w / total_w for w in weights]
cells = [f"cell_{i:02d}" for i in range(N_CELLS)]

stream = rng.choices(cells, weights=probs, k=N_EVENTS)

# ─── 1. EXACT ─────────────────────────────────────────────────────────────────

def exact_topk(stream, k):
    counts = collections.Counter(stream)
    return counts.most_common(k), counts


# ─── 2. MISRA-GRIES ───────────────────────────────────────────────────────────

def misra_gries(stream, k_prime):
    counters = {}
    for x in stream:
        if x in counters:
            counters[x] += 1
        elif len(counters) < k_prime:
            counters[x] = 1
        else:
            # decrement all, evict zeros
            to_del = [k for k, v in counters.items() if v <= 1]
            for k_ in to_del:
                del counters[k_]
            counters = {k_: v - 1 for k_, v in counters.items()}
    return counters


# ─── 3. SPACE-SAVING ──────────────────────────────────────────────────────────

def space_saving(stream, k_prime):
    """Returns dict of {key: (estimated_count, max_error)}"""
    # stored as {key: [count, error]}
    counters = {}
    for x in stream:
        if x in counters:
            counters[x][0] += 1
        elif len(counters) < k_prime:
            counters[x] = [1, 0]
        else:
            # find min
            min_key = min(counters, key=lambda k_: counters[k_][0])
            min_val = counters[min_key][0]
            del counters[min_key]
            counters[x] = [min_val + 1, min_val]
    return {k_: (v[0], v[1]) for k_, v in counters.items()}


# ─── 4. COUNT-MIN SKETCH + HEAP ───────────────────────────────────────────────

class CountMinSketch:
    def __init__(self, epsilon, delta):
        self.w = math.ceil(math.e / epsilon)
        self.d = math.ceil(math.log(1.0 / delta))
        self.table = [[0] * self.w for _ in range(self.d)]
        self.seeds = [i * 2654435761 for i in range(1, self.d + 1)]

    def _hash(self, x, seed):
        h = hashlib.md5((str(seed) + x).encode()).digest()
        return struct.unpack("<Q", h[:8])[0] % self.w

    def update(self, x):
        for i, seed in enumerate(self.seeds):
            self.table[i][self._hash(x, seed)] += 1

    def query(self, x):
        return min(self.table[i][self._hash(x, seed)]
                   for i, seed in enumerate(self.seeds))

    def topk(self, candidates, k):
        estimates = {c: self.query(c) for c in candidates}
        return sorted(estimates.items(), key=lambda x: -x[1])[:k]


def count_min_topk(stream, k, epsilon=0.01, delta=0.01):
    cms = CountMinSketch(epsilon, delta)
    seen = set()
    for x in stream:
        cms.update(x)
        seen.add(x)
    return cms.topk(seen, k), cms


# ─── 5. LOSSY COUNTING ────────────────────────────────────────────────────────

def lossy_counting(stream, epsilon):
    b = math.ceil(1.0 / epsilon)
    counters = {}   # key → (count, bucket_id_when_inserted)
    n = 0
    bucket_id = 1
    for x in stream:
        n += 1
        if x in counters:
            counters[x] = (counters[x][0] + 1, counters[x][1])
        else:
            counters[x] = (1, bucket_id - 1)
        if n % b == 0:
            # evict items where count + delta <= bucket_id
            counters = {k_: v for k_, v in counters.items()
                        if v[0] + v[1] > bucket_id}
            bucket_id += 1
    return {k_: v[0] for k_, v in counters.items()}


# ─── RUN ALL ──────────────────────────────────────────────────────────────────

exact_topk_list, exact_full = exact_topk(stream, K)
exact_dict = dict(exact_topk_list)
true_topk_keys = [k for k, _ in exact_topk_list]

mg_counters = misra_gries(stream, K_PRIME)
mg_topk = sorted(mg_counters.items(), key=lambda x: -x[1])[:K]

ss_counters = space_saving(stream, K_PRIME)
ss_topk = sorted(ss_counters.items(), key=lambda x: -x[1][0])[:K]
ss_topk_flat = [(k, v[0]) for k, v in ss_topk]

cms_topk, cms_obj = count_min_topk(stream, K, epsilon=0.01, delta=0.01)

lc_counters = lossy_counting(stream, EPSILON)
lc_topk = sorted(lc_counters.items(), key=lambda x: -x[1])[:K]


# ─── ACCURACY ─────────────────────────────────────────────────────────────────

def precision_at_k(predicted_keys, true_keys):
    return len(set(predicted_keys) & set(true_keys)) / len(true_keys)

def avg_relative_error(predicted, true_dict):
    errors = []
    for k_, est in predicted:
        if k_ in true_dict:
            errors.append(abs(est - true_dict[k_]) / true_dict[k_])
    return np.mean(errors) if errors else float("nan")

algos = {
    "Exact":          exact_topk_list,
    "Misra-Gries":    mg_topk,
    "Space-Saving":   ss_topk_flat,
    "Count-Min":      cms_topk,
    "Lossy Counting": lc_topk,
}

p_at_k = {}
are     = {}
for name, topk in algos.items():
    keys = [k for k, _ in topk]
    p_at_k[name] = precision_at_k(keys, true_topk_keys)
    are[name]    = avg_relative_error(topk, exact_full)

# memory: number of counters each algo maintains
memory = {
    "Exact":          len(exact_full),
    "Misra-Gries":    len(mg_counters),
    "Space-Saving":   len(ss_counters),
    "Count-Min":      cms_obj.w * cms_obj.d,
    "Lossy Counting": len(lc_counters),
}

# ─── PLOT ─────────────────────────────────────────────────────────────────────

COLORS = {
    "Exact":          "#2196F3",
    "Misra-Gries":    "#FF9800",
    "Space-Saving":   "#4CAF50",
    "Count-Min":      "#9C27B0",
    "Lossy Counting": "#F44336",
}

fig = plt.figure(figsize=(18, 14))
fig.suptitle(
    f"Top-K Heavy Hitter Algorithms — Synthetic Stream\n"
    f"N={N_EVENTS:,} events · {N_CELLS} unique cells · K={K} · ε={EPSILON}",
    fontsize=14, fontweight="bold", y=0.98
)

gs = gridspec.GridSpec(3, 2, figure=fig, hspace=0.45, wspace=0.35)

# ── (0,0) True distribution (Zipf) ───────────────────────────────────────────
ax0 = fig.add_subplot(gs[0, 0])
top20_keys = [k for k, _ in exact_full.most_common(20)]
top20_vals = [exact_full[k] for k in top20_keys]
bar_colors = ["#2196F3" if k in true_topk_keys else "#BBDEFB" for k in top20_keys]
ax0.bar(range(20), top20_vals, color=bar_colors)
ax0.set_xticks(range(20))
ax0.set_xticklabels(top20_keys, rotation=45, ha="right", fontsize=7)
ax0.set_title("True Distribution (top-20 cells)", fontweight="bold")
ax0.set_ylabel("True count")
ax0.axvline(K - 0.5, color="red", linestyle="--", linewidth=1, label=f"K={K} cutoff")
ax0.legend(fontsize=8)

# ── (0,1) Estimated vs True count per algo ───────────────────────────────────
ax1 = fig.add_subplot(gs[0, 1])
x_pos = np.arange(K)
bar_width = 0.13
true_vals = [exact_full[k] for k in true_topk_keys]

ax1.bar(x_pos - 2.5*bar_width, true_vals, bar_width, label="Exact", color=COLORS["Exact"])
for i, (name, topk) in enumerate(list(algos.items())[1:], 1):
    topk_dict = dict(topk)
    vals = [topk_dict.get(k, 0) for k in true_topk_keys]
    ax1.bar(x_pos + (i - 2.5)*bar_width, vals, bar_width,
            label=name, color=list(COLORS.values())[i])

ax1.set_xticks(x_pos)
ax1.set_xticklabels(true_topk_keys, rotation=45, ha="right", fontsize=7)
ax1.set_title("Estimated Count vs True Count (top-K keys)", fontweight="bold")
ax1.set_ylabel("Count")
ax1.legend(fontsize=8)

# ── (1,0) Precision@K ────────────────────────────────────────────────────────
ax2 = fig.add_subplot(gs[1, 0])
names = list(p_at_k.keys())
vals  = list(p_at_k.values())
bars = ax2.bar(names, vals, color=[COLORS[n] for n in names])
ax2.set_ylim(0, 1.15)
ax2.set_title(f"Precision@{K} (fraction of true top-K found)", fontweight="bold")
ax2.set_ylabel("Precision@K")
ax2.axhline(1.0, color="gray", linestyle="--", linewidth=1)
for bar, v in zip(bars, vals):
    ax2.text(bar.get_x() + bar.get_width()/2, v + 0.02,
             f"{v:.2f}", ha="center", va="bottom", fontsize=10, fontweight="bold")
ax2.set_xticks(range(len(names)))
ax2.set_xticklabels(names, rotation=15, ha="right")

# ── (1,1) Average Relative Error ─────────────────────────────────────────────
ax3 = fig.add_subplot(gs[1, 1])
are_vals = [are[n] for n in names]
bars = ax3.bar(names, are_vals, color=[COLORS[n] for n in names])
ax3.set_title("Average Relative Error (lower = better)", fontweight="bold")
ax3.set_ylabel("ARE = |est − true| / true")
for bar, v in zip(bars, are_vals):
    ax3.text(bar.get_x() + bar.get_width()/2, v + 0.002,
             f"{v:.3f}", ha="center", va="bottom", fontsize=10, fontweight="bold")
ax3.set_xticks(range(len(names)))
ax3.set_xticklabels(names, rotation=15, ha="right")

# ── (2,0) Memory (counter count) ─────────────────────────────────────────────
ax4 = fig.add_subplot(gs[2, 0])
mem_vals = [memory[n] for n in names]
bars = ax4.bar(names, mem_vals, color=[COLORS[n] for n in names])
ax4.set_title("Memory Usage (# counters maintained)", fontweight="bold")
ax4.set_ylabel("# counters")
ax4.axhline(K, color="green", linestyle=":", linewidth=1.5, label=f"K={K} (ideal min)")
ax4.legend(fontsize=8)
for bar, v in zip(bars, mem_vals):
    ax4.text(bar.get_x() + bar.get_width()/2, v + 1,
             str(v), ha="center", va="bottom", fontsize=9, fontweight="bold")
ax4.set_xticks(range(len(names)))
ax4.set_xticklabels(names, rotation=15, ha="right")

# ── (2,1) Error per item for top-K ───────────────────────────────────────────
ax5 = fig.add_subplot(gs[2, 1])
for name, topk in algos.items():
    if name == "Exact":
        continue
    topk_dict = dict(topk)
    rel_errors = []
    for k_ in true_topk_keys:
        est = topk_dict.get(k_, 0)
        true_v = exact_full[k_]
        rel_errors.append(abs(est - true_v) / true_v)
    ax5.plot(range(1, K + 1), rel_errors, marker="o", label=name,
             color=COLORS[name], linewidth=2, markersize=5)

ax5.set_xticks(range(1, K + 1))
ax5.set_xticklabels([f"rank {i}" for i in range(1, K + 1)],
                    rotation=35, ha="right", fontsize=7)
ax5.set_title("Relative Error per Rank Position", fontweight="bold")
ax5.set_ylabel("Relative error")
ax5.legend(fontsize=8)
ax5.axhline(EPSILON, color="gray", linestyle="--", linewidth=1, label=f"ε={EPSILON}")

plt.savefig("sketches_demo.png", dpi=150, bbox_inches="tight")
print("Saved: sketches_demo.png")

# ── print summary table ───────────────────────────────────────────────────────
print(f"\n{'Algorithm':<20} {'Precision@K':>12} {'ARE':>10} {'# Counters':>12}")
print("-" * 56)
for n in names:
    print(f"{n:<20} {p_at_k[n]:>12.2f} {are[n]:>10.4f} {memory[n]:>12}")
