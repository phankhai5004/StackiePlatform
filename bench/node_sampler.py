#!/usr/bin/env python3
"""Per-node /proc resource sampler — runs ON a cluster node (stdlib only).

Samples RSS + CPU% of processes whose cmdline matches a regex, every
--interval seconds, writing one CSV row per tick. On SIGTERM/SIGINT writes a
summary JSON alongside the CSV.

CPU% convention: 100% = one fully-busy logical core. A node with 8 cores fully
saturated reports 800%. This maps directly to vcpu-hours:
    vcpu_hr = (cpu_pct_avg / 100) * runtime_hr

Matching patterns (passed via --pattern):
    python : python_baseline/topk.py
    spark  : CoarseGrainedExecutorBackend   (also driver if on this node)
    flink  : TaskManagerRunner

Usage (launched by sample_resources.py on each node):
    python3 node_sampler.py --pattern 'CoarseGrainedExecutorBackend' \
        --interval 2 --out /tmp/sample_<run_id>_<node>.csv
"""
import argparse
import json
import os
import re
import signal
import sys
import time

CLK_TCK = os.sysconf("SC_CLK_TCK")

_stop = False


def _handle_stop(signum, frame):
    global _stop
    _stop = True


def read_cmdline(pid: str) -> str:
    try:
        with open(f"/proc/{pid}/cmdline", "rb") as f:
            return f.read().replace(b"\x00", b" ").decode("utf-8", "replace")
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        return ""


def read_rss_kb(pid: str) -> int:
    """VmRSS in kB from /proc/<pid>/status."""
    try:
        with open(f"/proc/{pid}/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1])
    except (FileNotFoundError, ProcessLookupError, PermissionError):
        pass
    return 0


def read_jiffies(pid: str) -> int:
    """utime + stime (fields 14,15) from /proc/<pid>/stat."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            data = f.read()
        # comm may contain spaces/parens; split after the closing paren.
        rparen = data.rfind(")")
        fields = data[rparen + 2:].split()
        utime = int(fields[11])   # field 14 overall (0-indexed after comm+state)
        stime = int(fields[12])   # field 15
        return utime + stime
    except (FileNotFoundError, ProcessLookupError, PermissionError, IndexError, ValueError):
        return 0


def match_pids(pat: re.Pattern) -> list[str]:
    pids = []
    for pid in os.listdir("/proc"):
        if not pid.isdigit():
            continue
        if pat.search(read_cmdline(pid)):
            pids.append(pid)
    return pids


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pattern", required=True, help="regex matched against process cmdline")
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--out", required=True, help="CSV output path")
    ap.add_argument("--node", default=os.uname().nodename)
    args = ap.parse_args()

    signal.signal(signal.SIGTERM, _handle_stop)
    signal.signal(signal.SIGINT, _handle_stop)

    pat = re.compile(args.pattern)
    prev_jiffies: dict[str, int] = {}
    prev_t = None

    rss_samples: list[float] = []
    cpu_samples: list[float] = []

    with open(args.out, "w") as out:
        out.write("epoch,n_procs,rss_mb,cpu_pct\n")
        while not _stop:
            now = time.time()
            pids = match_pids(pat)

            rss_kb_total = 0
            cur_jiffies: dict[str, int] = {}
            for pid in pids:
                rss_kb_total += read_rss_kb(pid)
                cur_jiffies[pid] = read_jiffies(pid)

            rss_mb = rss_kb_total / 1024.0

            cpu_pct = 0.0
            if prev_t is not None:
                dt = now - prev_t
                if dt > 0:
                    delta_j = 0
                    for pid, j in cur_jiffies.items():
                        if pid in prev_jiffies:
                            d = j - prev_jiffies[pid]
                            if d > 0:
                                delta_j += d
                    # cores = jiffies/sec / clk_tck ; pct = cores * 100
                    cpu_pct = (delta_j / CLK_TCK / dt) * 100.0

            out.write(f"{now:.3f},{len(pids)},{rss_mb:.2f},{cpu_pct:.2f}\n")
            out.flush()

            # First tick has no CPU delta; record RSS always, CPU from 2nd tick.
            rss_samples.append(rss_mb)
            if prev_t is not None:
                cpu_samples.append(cpu_pct)

            prev_jiffies = cur_jiffies
            prev_t = now

            # Sleep in small slices so SIGTERM is responsive.
            slept = 0.0
            while slept < args.interval and not _stop:
                time.sleep(min(0.25, args.interval - slept))
                slept += 0.25

    # Summary — only count ticks where procs were actually present.
    rss_nonzero = [r for r in rss_samples if r > 0]
    summary = {
        "node": args.node,
        "pattern": args.pattern,
        "n_ticks": len(rss_samples),
        "rss_mb_avg": (sum(rss_nonzero) / len(rss_nonzero)) if rss_nonzero else 0.0,
        "rss_mb_max": max(rss_samples) if rss_samples else 0.0,
        "cpu_pct_avg": (sum(cpu_samples) / len(cpu_samples)) if cpu_samples else 0.0,
        "cpu_pct_max": max(cpu_samples) if cpu_samples else 0.0,
    }
    with open(args.out + ".summary.json", "w") as f:
        json.dump(summary, f)
    print(f"[node_sampler:{args.node}] {summary}", file=sys.stderr)


if __name__ == "__main__":
    main()
