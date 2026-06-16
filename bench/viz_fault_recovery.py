"""R2 SPE fault-recovery viz (Spark vs Flink), mirrors streamline Fig. 10.

Reads the latest results/fault/fault_<engine>_*_timeseries.csv for each engine
and plots throughput (top) and end-to-end latency (bottom) over time, with the
fault / restore / recovered events annotated. Also writes a recovery summary
table to results/thesis_tables/fault_recovery.csv.
"""
import csv
import glob
from pathlib import Path

import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parent.parent
FIG = ROOT / "thesis_report" / "graphics" / "Evaluation"
FIG.mkdir(parents=True, exist_ok=True)

plt.rcParams.update({
    "font.size": 10, "axes.titlesize": 11, "axes.labelsize": 10,
    "legend.fontsize": 9, "pdf.fonttype": 42,
    "savefig.dpi": 150, "savefig.bbox": "tight",
})

COLORS = {"spark": "#E25822", "flink": "#1f77b4"}


def latest(engine: str):
    files = sorted(glob.glob(str(ROOT / "results" / "fault" /
                                 f"fault_{engine}_*_timeseries.csv")))
    return files[-1] if files else None


def load(path: str):
    rows = list(csv.DictReader(open(path)))
    t = [int(r["t_s"]) for r in rows]
    thr = [int(r["throughput"]) for r in rows if r["throughput"] != ""]
    lag = [int(r["lag"]) for r in rows]
    lat = [float(r["latency_ms"]) if r["latency_ms"] not in ("", "NA") else None
           for r in rows]
    ev = {r["event"]: int(r["t_s"]) for r in rows}
    return rows, t, thr, lag, lat, ev


def main():
    present = [e for e in ("spark", "flink") if latest(e)]
    if not present:
        print("no fault-recovery timeseries found in results/fault/")
        return

    fig, axes = plt.subplots(2, 1, figsize=(9, 6), sharex=True)
    table = []

    for eng in present:
        path = latest(eng)
        rows, t, _, lag, lat, ev = load(path)
        # throughput series aligned to rows that have it
        tt = [int(r["t_s"]) for r in rows if r["throughput"] != ""]
        thr = [int(r["throughput"]) for r in rows if r["throughput"] != ""]
        c = COLORS[eng]
        axes[0].plot(tt, thr, lw=2, color=c, label=f"{eng}")
        lt = [x for x in zip(t, lat) if x[1] is not None]
        if lt:
            axes[1].plot([a for a, _ in lt], [b for _, b in lt],
                         lw=2, color=c, label=f"{eng}")

        fault_t = ev.get("fault_injected")
        restore_t = ev.get("worker_restored")
        recov_t = ev.get("recovered")
        for ax in axes:
            if fault_t is not None:
                ax.axvspan(fault_t, restore_t if restore_t else fault_t,
                           color="grey", alpha=0.12)
        # recovery metrics
        healthy_thr = [int(r["throughput"]) for r in rows
                       if r["event"] == "healthy" and r["throughput"] != ""]
        deg_thr = [int(r["throughput"]) for r in rows
                   if r["event"] == "degraded" and r["throughput"] != ""]
        base = sorted(healthy_thr)[len(healthy_thr)//2] if healthy_thr else 0
        min_deg = min(deg_thr) if deg_thr else 0
        drop_pct = round(100 * (base - min_deg) / base, 1) if base else None
        rec_time = (recov_t - fault_t) if (recov_t and fault_t) else None
        table.append({
            "engine": eng, "baseline_thr": base, "min_thr_degraded": min_deg,
            "throughput_drop_pct": drop_pct, "peak_lag": max(lag) if lag else 0,
            "recovery_time_s": rec_time,
        })

    axes[0].set_ylabel("Throughput (records/s)")
    axes[0].set_title("SPE fault recovery: worker disconnect on stackie2")
    axes[0].grid(alpha=0.3); axes[0].legend(loc="lower right")
    axes[1].set_ylabel("Sink latency (ms)")
    axes[1].set_xlabel("Time since start (s)")
    axes[1].grid(alpha=0.3); axes[1].legend(loc="upper right")
    # annotate the shaded fault window once
    axes[0].text(0.01, 0.95, "shaded = worker down", transform=axes[0].transAxes,
                 fontsize=8, va="top", color="grey")

    plt.tight_layout()
    plt.savefig(FIG / "eval_fault_recovery.pdf")
    plt.savefig(FIG / "eval_fault_recovery.png", dpi=110)
    plt.close()
    print("Saved eval_fault_recovery.pdf")

    out_csv = ROOT / "results" / "thesis_tables" / "fault_recovery.csv"
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    with open(out_csv, "w", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=list(table[0].keys()))
        w.writeheader(); w.writerows(table)
    print(f"Saved {out_csv}")
    for r in table:
        print("  ", r)


if __name__ == "__main__":
    main()
