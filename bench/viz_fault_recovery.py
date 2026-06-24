"""R2 SPE fault-recovery viz (Spark / Flink), mirrors streamline Fig. 10.

Reads the latest results/fault/fault_<engine>_*_timeseries.csv per engine and
plots, over time: cumulative sink output (top) and sink latency (bottom), with
the worker-down window shaded and the recovery point marked. Cumulative sink
rows are used instead of an instantaneous rate because the windowed sink emits
in bursts (K rows per slide); the cumulative curve shows a clean plateau while
the engine is stalled and resumes its slope on recovery.

Also writes results/thesis_tables/fault_recovery.csv.

CSV columns: epoch_s,t_s,event,throughput,lag,latency_ms,sink_rows,window_end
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


def latest(engine):
    fs = sorted(glob.glob(str(ROOT / "results" / "fault" /
                              f"fault_{engine}_*_timeseries.csv")))
    return fs[-1] if fs else None


def load(path):
    rows = list(csv.DictReader(open(path)))
    return rows


def fnum(v, d=0.0):
    try:
        return float(v)
    except (TypeError, ValueError):
        return d


def main():
    present = [e for e in ("spark", "flink") if latest(e)]
    if not present:
        print("no fault-recovery timeseries in results/fault/")
        return

    fig, axes = plt.subplots(2, 1, figsize=(9, 6), sharex=True)
    table = []

    for eng in present:
        rows = load(latest(eng))
        t = [int(r["t_s"]) for r in rows]
        rowsn = [int(fnum(r.get("sink_rows", 0))) for r in rows]
        lat = [fnum(r["latency_ms"], None) if r.get("latency_ms") not in ("", "NA", None) else None
               for r in rows]
        we = [int(fnum(r.get("window_end", 0))) for r in rows]
        ev = {r["event"]: int(r["t_s"]) for r in rows}
        c = COLORS[eng]

        axes[0].plot(t, rowsn, lw=2, marker=".", color=c, label=eng)
        lt = [(a, b) for a, b in zip(t, lat) if b is not None]
        if lt:
            axes[1].plot([a for a, _ in lt], [b/1000.0 for _, b in lt],
                         lw=2, marker=".", color=c, label=eng)

        fault_t = ev.get("fault_injected")
        restore_t = ev.get("worker_restored")
        recov_t = ev.get("recovered")
        for ax in axes:
            if fault_t is not None and restore_t is not None:
                ax.axvspan(fault_t, restore_t, color="grey", alpha=0.13)
            if recov_t is not None:
                ax.axvline(recov_t, color=c, ls=":", lw=1.3)

        # emission stall: time from fault until window_end next advances; if it
        # never advances again, the engine did not resume emitting (no recovery)
        stall = 0
        emit_resumed = "n/a"
        if fault_t is not None:
            seg = [(t[i], we[i]) for i in range(len(t)) if t[i] >= fault_t]
            we0 = seg[0][1] if seg else 0
            adv = [tt for tt, w in seg if w > we0]
            if adv:
                emit_resumed, stall = "yes", adv[0] - fault_t
            elif seg:
                emit_resumed, stall = "no", seg[-1][0] - fault_t
        table.append({
            "engine": eng,
            "emit_resumed": emit_resumed,
            "stall_s": stall,
            "recovery_time_s": (recov_t - fault_t) if (recov_t and fault_t) else None,
            "sink_rows_total": rowsn[-1] if rowsn else 0,
        })

    axes[0].set_ylabel("Cumulative sink rows")
    axes[0].set_title("SPE fault recovery: worker disconnect on stackie2 "
                      "(shaded = worker down; dotted = recovered)")
    axes[0].grid(alpha=0.3); axes[0].legend(loc="upper left")
    axes[1].set_ylabel("Sink latency (s)")
    axes[1].set_xlabel("Time since start (s)")
    axes[1].grid(alpha=0.3); axes[1].legend(loc="upper right")

    plt.tight_layout()
    plt.savefig(FIG / "eval_fault_recovery.pdf")
    plt.savefig(FIG / "eval_fault_recovery.png", dpi=110)
    plt.close()
    print("Saved eval_fault_recovery.pdf")

    out = ROOT / "results" / "thesis_tables" / "fault_recovery.csv"
    out.parent.mkdir(parents=True, exist_ok=True)
    with open(out, "w", newline="") as fp:
        w = csv.DictWriter(fp, fieldnames=list(table[0].keys()))
        w.writeheader(); w.writerows(table)
    print(f"Saved {out}")
    for r in table:
        print("  ", r)


if __name__ == "__main__":
    main()
