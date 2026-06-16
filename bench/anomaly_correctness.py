"""
Correctness checks for the anomaly axis (separate from accuracy).

C2 (cross-implementation): the Java detectors used by the native-JVM Flink job must
produce the same scores as the Python detectors used by Spark/Python on an identical
input series. This feeds a fixed pseudo-random speed series (with an injected dip)
through both and asserts the prequential score streams agree within a float tolerance.
hst is Python/River only, so only ewma_z / welford_z / pagehinkley are checked.

C1 (cross-engine) is a separate Doris query (see --c1) that compares cell_anomalies
flags across spark/python/flink for accuracy-mode runs of the same detector.

Usage:
    uv run python bench/anomaly_correctness.py --c2          # build Java + compare
    uv run python bench/anomaly_correctness.py --c1 --slice medium --detector ewma_z
"""
from __future__ import annotations

import argparse
import random
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))
from stackie.detectors import make_detector

JAVA_DETECTORS = ["ewma_z", "welford_z", "pagehinkley"]
DCHECK_DIR = Path("/tmp/dcheck")


def make_series(n: int = 400, seed: int = 7) -> list[float]:
    rng = random.Random(seed)
    s = [30 + rng.gauss(0, 2) for _ in range(n)]
    for i in range(200, 230):      # injected congestion dip
        s[i] = 5 + rng.gauss(0, 1)
    return s


def python_scores(algo: str, series: list[float]) -> list[float]:
    det = make_detector(algo)
    out = []
    for v in series:
        out.append(float(det.score(v)))
        det.update(v)
    return out


def build_java() -> bool:
    DCHECK_DIR.mkdir(parents=True, exist_ok=True)
    src = ROOT / "engines" / "flink" / "java" / "anomaly"
    r = subprocess.run(
        ["javac", "-d", str(DCHECK_DIR), str(src / "Detectors.java"),
         str(src / "DetectorCheck.java")],
        capture_output=True, text=True)
    if r.returncode != 0:
        print("[c2] javac failed:\n" + r.stderr, file=sys.stderr)
        return False
    return True


def java_scores(algo: str, series: list[float]) -> list[float]:
    inp = "\n".join(repr(v) for v in series) + "\n"
    r = subprocess.run(["java", "-cp", str(DCHECK_DIR), "anomaly.DetectorCheck", algo],
                       input=inp, capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError(f"java run failed: {r.stderr}")
    return [float(x) for x in r.stdout.split()]


def run_c2(tol: float = 1e-6) -> int:
    if not build_java():
        return 1
    series = make_series()
    ok = True
    print(f"{'detector':12s} {'n':>4} {'max_abs_diff':>14} {'result':>8}")
    for algo in JAVA_DETECTORS:
        py = python_scores(algo, series)
        jv = java_scores(algo, series)
        if len(py) != len(jv):
            print(f"{algo:12s} length mismatch py={len(py)} jv={len(jv)}")
            ok = False
            continue
        maxd = max(abs(a - b) for a, b in zip(py, jv))
        passed = maxd <= tol
        ok = ok and passed
        print(f"{algo:12s} {len(py):>4} {maxd:>14.2e} {'PASS' if passed else 'FAIL':>8}")
    print("\n[c2]", "all detectors match within tol" if ok else "MISMATCH - investigate")
    return 0 if ok else 1


def run_c1(slice_name: str, detector: str) -> int:
    """Compare cell_anomalies flags across engines for accuracy-mode runs."""
    import pymysql
    from stackie.common import DORIS_FE, DORIS_MYSQL_PORT, DORIS_USER, DORIS_PASS
    conn = pymysql.connect(host=DORIS_FE, port=DORIS_MYSQL_PORT, user=DORIS_USER,
                           password=DORIS_PASS, database="ufms",
                           cursorclass=pymysql.cursors.DictCursor)
    try:
        with conn.cursor() as cur:
            # latest accuracy-mode run per engine for this detector
            cur.execute("""
                SELECT engine, MAX(run_id) AS run_id FROM cell_anomalies
                WHERE detector=%s GROUP BY engine
            """, (detector,))
            runs = {r["engine"]: r["run_id"] for r in cur.fetchall()}
            print("[c1] runs:", runs)
            if len(runs) < 2:
                print("[c1] need >=2 engines; run A2 accuracy-mode first.")
                return 1
            # pairwise flag agreement on shared (window_end, cell_id)
            engines = list(runs)
            for i in range(len(engines)):
                for j in range(i + 1, len(engines)):
                    e1, e2 = engines[i], engines[j]
                    cur.execute("""
                        SELECT
                          SUM(CASE WHEN a.is_anomaly=b.is_anomaly THEN 1 ELSE 0 END) agree,
                          COUNT(*) total
                        FROM cell_anomalies a JOIN cell_anomalies b
                          ON a.window_end=b.window_end AND a.cell_id=b.cell_id
                        WHERE a.run_id=%s AND b.run_id=%s
                    """, (runs[e1], runs[e2]))
                    r = cur.fetchone()
                    tot = r["total"] or 0
                    agree = r["agree"] or 0
                    pct = 100 * agree / tot if tot else 0
                    print(f"[c1] {e1} vs {e2}: {agree}/{tot} flags agree ({pct:.2f}%)")
    finally:
        conn.close()
    return 0


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--c2", action="store_true", help="cross-impl Python vs Java")
    ap.add_argument("--c1", action="store_true", help="cross-engine flag agreement")
    ap.add_argument("--slice", default="medium")
    ap.add_argument("--detector", default="ewma_z")
    ap.add_argument("--tol", type=float, default=1e-6)
    args = ap.parse_args()
    rc = 0
    if args.c2:
        rc |= run_c2(args.tol)
    if args.c1:
        rc |= run_c1(args.slice, args.detector)
    if not (args.c2 or args.c1):
        rc = run_c2(args.tol)
    sys.exit(rc)


if __name__ == "__main__":
    main()
