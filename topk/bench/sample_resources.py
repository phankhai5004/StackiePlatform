#!/usr/bin/env python3
"""Cluster resource-sampling orchestrator for the top-K bench harness.

Launches bench/node_sampler.py on each relevant cluster node, runs until it
receives SIGTERM, then stops the remote samplers, collects per-node summaries,
and writes a single aggregated cluster summary JSON.

Cluster RSS / CPU are SUMMED across nodes (cluster-total cost model, decision C3):
    rss_mb_avg  = Σ node.rss_mb_avg
    rss_mb_max  = Σ node.rss_mb_max
    cpu_pct_avg = Σ node.cpu_pct_avg   (100% = one core; 2400% = 24 cores cluster-wide)

Engine → (cmdline pattern, nodes):
    python : engines/python/topk.py , [stackie1]        (single-node baseline)
    spark  : org.apache.spark        , all 3 nodes        (driver + executors)
    flink  : org.apache.flink        , all 3 nodes        (JM + TMs)

Usage (from run.sh):
    nohup python3 bench/sample_resources.py --engine spark --run-id <id> \
        --out <out_dir>/resources.json &
    SAMPLER_PID=$!
    ...steady state...
    kill -TERM $SAMPLER_PID    # triggers stop + aggregate + write
"""
import argparse
import json
import os
import signal
import subprocess
import sys
import time

# Node list: override for a different cluster, e.g. BENCH_NODES="bd-2 bd-3 bd-4 bd-5 bd-6".
ALL_NODES = os.environ.get("BENCH_NODES", "stackie1 stackie2 stackie3").split()
LOCAL_SAMPLER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "node_sampler.py")
REMOTE_SAMPLER = "/tmp/node_sampler.py"

ENGINE_CFG = {
    "python": {"pattern": r"engines/python/(topk|anomaly)\.py", "nodes": ["stackie1"]},
    "spark":  {"pattern": r"org\.apache\.spark",        "nodes": ALL_NODES},
    "flink":  {"pattern": r"org\.apache\.flink",        "nodes": ALL_NODES},
    "dask":   {"pattern": r"distributed\.cli\.dask_worker|engines/dask/topk",
               "nodes": ALL_NODES},
}

_stop = False


def _handle_stop(signum, frame):
    global _stop
    _stop = True


def sh(cmd: list[str], timeout: int = 20) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--engine", required=True, choices=list(ENGINE_CFG))
    ap.add_argument("--run-id", required=True, dest="run_id")
    ap.add_argument("--out", required=True, help="aggregated cluster summary JSON path")
    ap.add_argument("--interval", type=float, default=2.0)
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    cfg = ENGINE_CFG[args.engine]
    pattern = cfg["pattern"]
    nodes = cfg["nodes"]

    remote_csv = {n: f"/tmp/sample_{args.run_id}_{n}.csv" for n in nodes}
    remote_pid: dict[str, str] = {}

    # 1. Distribute sampler + launch on each node.
    for n in nodes:
        try:
            sh(["scp", "-q", "-o", "ConnectTimeout=5", LOCAL_SAMPLER, f"{n}:{REMOTE_SAMPLER}"])
            launch = (
                f"nohup python3 {REMOTE_SAMPLER} --pattern '{pattern}' "
                f"--interval {args.interval} --out {remote_csv[n]} --node {n} "
                f"> /tmp/sampler_{args.run_id}_{n}.log 2>&1 < /dev/null & echo $!"
            )
            r = sh(["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=5", n, launch])
            pid = r.stdout.strip().split("\n")[-1]
            if pid.isdigit():
                remote_pid[n] = pid
                print(f"[sample_resources] {n}: sampler pid={pid}", file=sys.stderr)
            else:
                print(f"[sample_resources] WARN {n}: no pid ({r.stdout!r} {r.stderr!r})", file=sys.stderr)
        except Exception as e:
            print(f"[sample_resources] WARN {n}: launch failed: {e}", file=sys.stderr)

    # 2. Idle until SIGTERM.
    while not _stop:
        time.sleep(0.25)

    # 3. Stop remote samplers (SIGTERM → they write .summary.json).
    for n, pid in remote_pid.items():
        try:
            sh(["ssh", "-o", "BatchMode=yes", n, f"kill -TERM {pid} 2>/dev/null || true"])
        except Exception as e:
            print(f"[sample_resources] WARN {n}: stop failed: {e}", file=sys.stderr)

    time.sleep(2)  # let summaries flush

    # 4. Collect + aggregate.
    agg = {
        "engine": args.engine, "run_id": args.run_id, "nodes": nodes,
        "rss_mb_avg": 0.0, "rss_mb_max": 0.0, "cpu_pct_avg": 0.0, "cpu_pct_max": 0.0,
        "per_node": {},
    }
    for n in remote_pid:
        try:
            r = sh(["ssh", "-o", "BatchMode=yes", n, f"cat {remote_csv[n]}.summary.json 2>/dev/null || true"])
            if r.stdout.strip():
                s = json.loads(r.stdout.strip())
                agg["per_node"][n] = s
                agg["rss_mb_avg"]  += s.get("rss_mb_avg", 0.0)
                agg["rss_mb_max"]  += s.get("rss_mb_max", 0.0)
                agg["cpu_pct_avg"] += s.get("cpu_pct_avg", 0.0)
                agg["cpu_pct_max"] += s.get("cpu_pct_max", 0.0)
        except Exception as e:
            print(f"[sample_resources] WARN {n}: collect failed: {e}", file=sys.stderr)

    with open(args.out, "w") as f:
        json.dump(agg, f, indent=2)
    print(f"[sample_resources] wrote {args.out}: "
          f"rss_avg={agg['rss_mb_avg']:.0f}MB cpu_avg={agg['cpu_pct_avg']:.0f}%", file=sys.stderr)


if __name__ == "__main__":
    main()
