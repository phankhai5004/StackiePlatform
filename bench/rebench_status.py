"""
Re-benchmark progress, derived from Doris bench_results (the source of truth).

Any Claude Code session (or human) can run this to see exactly which re-bench
cells are done and which remain, without trusting a hand-maintained ledger: it
reads the actual rows tagged by RUN_TAG. See docs/REBENCH_PLAN.md.

    uv run python bench/rebench_status.py                 # default tags ord / perf
    uv run python bench/rebench_status.py --tag ord --target 2

Reports, per phase:
  - per-cell completion (reps done / target), mean P@K, mean ARE, std(P@K)
  - overall percent complete + the list of cells still to run
  - health flags: exact -> P@K=1.0/ARE=0; std(P@K)=0 (determinism); cross-engine
    equality for the shared (ss@0.01, exact@0.01) cells
"""
import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent))
import pymysql

from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS

ENGINES = ["spark", "python", "flink"]
EPS_GRID = [0.001, 0.005, 0.01, 0.02, 0.05]
ALGOS = ["exact", "ss", "mg", "cms", "lc"]
BASE_EPS = 0.01
ACC_RATE = 100000
PERF_RATES = [1000, 10000, 100000]


def fetch(tag):
    """All tagged bench_results rows, grouped per cell."""
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT engine, algo, epsilon, rate_rps,
                       COUNT(*)                    AS n,
                       AVG(precision_at_k)         AS pk,
                       STDDEV_SAMP(precision_at_k) AS pk_std,
                       AVG(are)                    AS are,
                       AVG(processing_rate)        AS thr,
                       AVG(e2e_p95_ms)             AS p95
                FROM bench_results
                WHERE run_id LIKE %s AND precision_at_k IS NOT NULL
                GROUP BY engine, algo, epsilon, rate_rps
                """, (f"{tag}_%",))
            rows = cur.fetchall()
    finally:
        conn.close()
    return {(r["engine"], r["algo"], round(float(r["epsilon"]), 6), int(r["rate_rps"])): r
            for r in rows}


def acc_cells():
    cells = []
    for eps in EPS_GRID:                       # S1: ss epsilon sweep
        for eng in ENGINES:
            cells.append((eng, "ss", eps, ACC_RATE))
    for algo in ALGOS:                         # S2: algo sweep at base eps
        for eng in ENGINES:
            if eng == "flink" and algo == "cms":
                continue                       # documented OOM
            cells.append((eng, algo, BASE_EPS, ACC_RATE))
    seen, out = set(), []                      # dedup ss@0.01 shared by S1/S2
    for c in cells:
        k = (c[0], c[1], round(c[2], 6), c[3])
        if k not in seen:
            seen.add(k); out.append(c)
    return out


def perf_cells():
    return [(eng, "ss", BASE_EPS, rate) for rate in PERF_RATES for eng in ENGINES]


def fnum(v, fmt="{:.4f}"):
    return fmt.format(float(v)) if v is not None else "  -  "


def report(title, cells, data, target, perf=False):
    print(f"\n{'='*78}\n{title}  (target {target} reps/cell)\n{'='*78}")
    if perf:
        hdr = f"{'engine':7} {'algo':5} {'eps':>6} {'rate':>7} {'reps':>5}  {'thr/s':>9} {'p95ms':>8}"
    else:
        hdr = f"{'engine':7} {'algo':5} {'eps':>6} {'reps':>5}  {'P@K':>7} {'ARE':>7} {'std':>6}"
    print(hdr)
    print("-" * len(hdr))
    done = 0
    remaining = []
    for eng, algo, eps, rate in cells:
        r = data.get((eng, algo, round(eps, 6), rate))
        n = int(r["n"]) if r else 0
        complete = n >= target
        done += 1 if complete else 0
        mark = "OK " if complete else f"{n}/{target}"
        if not complete:
            remaining.append((eng, algo, eps, rate))
        if perf:
            print(f"{eng:7} {algo:5} {eps:>6} {rate:>7} {mark:>5}  "
                  f"{fnum(r and r['thr'], '{:.0f}'):>9} {fnum(r and r['p95'], '{:.0f}'):>8}")
        else:
            print(f"{eng:7} {algo:5} {eps:>6} {mark:>5}  "
                  f"{fnum(r and r['pk']):>7} {fnum(r and r['are']):>7} "
                  f"{fnum(r and r['pk_std'], '{:.3f}'):>6}")
    pct = 100.0 * done / len(cells) if cells else 0.0
    print(f"\n  {done}/{len(cells)} cells complete ({pct:.0f}%)")
    if remaining:
        print("  remaining:")
        for eng, algo, eps, rate in remaining:
            print(f"    - {eng}/{algo}/eps={eps}/{rate}rps")
    return remaining


def health(data, target):
    print(f"\n{'='*78}\nHEALTH CHECKS\n{'='*78}")
    issues = []
    # exact -> P@K=1.0, ARE=0
    for eng in ENGINES:
        r = data.get((eng, "exact", round(BASE_EPS, 6), ACC_RATE))
        if r and int(r["n"]) > 0:
            pk, are = float(r["pk"]), float(r["are"] or 0)
            ok = abs(pk - 1.0) < 1e-6 and are < 1e-6
            print(f"  exact {eng:7}: P@K={pk:.4f} ARE={are:.4f}  {'OK' if ok else 'CHECK'}")
            if not ok:
                issues.append(f"exact/{eng} not 1.0/0.0")
    # determinism: std(P@K)=0 across reps
    nonzero = [(k, float(r["pk_std"])) for k, r in data.items()
               if r.get("pk_std") not in (None,) and float(r["pk_std"] or 0) > 1e-9
               and int(r["n"]) >= 2 and k[3] == ACC_RATE]
    if nonzero:
        issues.append("nonzero P@K std (nondeterminism leak):")
        for k, s in nonzero:
            print(f"  NONDET {k[0]}/{k[1]}/eps={k[2]}: std={s:.4f}")
    else:
        print("  determinism: all accuracy cells with >=2 reps have std(P@K)=0  OK")
    # cross-engine equality on shared cells
    for algo in ("ss", "exact"):
        vals = {eng: data.get((eng, algo, round(BASE_EPS, 6), ACC_RATE)) for eng in ENGINES}
        pks = {e: round(float(v["pk"]), 4) for e, v in vals.items() if v}
        if len(pks) >= 2:
            agree = len(set(pks.values())) == 1
            print(f"  cross-engine {algo}@{BASE_EPS}: {pks}  {'OK' if agree else 'DIFFER'}")
            if not agree:
                issues.append(f"{algo}@{BASE_EPS} cross-engine P@K differ")
    print("\n  " + ("ALL CHECKS PASS" if not issues else f"{len(issues)} issue(s): " + "; ".join(issues)))


def main():
    ap = argparse.ArgumentParser(description="Re-bench progress from Doris bench_results")
    ap.add_argument("--tag", default="ord", help="accuracy-phase RUN_TAG (default ord)")
    ap.add_argument("--target", type=int, default=2, help="accuracy reps/cell target")
    ap.add_argument("--perf-tag", default="perf", help="performance-phase RUN_TAG")
    ap.add_argument("--perf-reps", type=int, default=5, help="performance reps/cell target")
    args = ap.parse_args()

    acc = fetch(args.tag)
    report(f"ACCURACY PHASE  (tag={args.tag})", acc_cells(), acc, args.target)
    health(acc, args.target)

    perf = fetch(args.perf_tag)
    report(f"PERFORMANCE PHASE  (tag={args.perf_tag})", perf_cells(), perf,
           args.perf_reps, perf=True)


if __name__ == "__main__":
    main()
