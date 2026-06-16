"""Network-condition sensitivity viz (Part C), mirrors streamline Figs. 6-7.

Reads the latest results/net/net_<engine>_*_summary.csv per engine and plots
end-to-end latency and throughput against injected link delay (and against loss
if loss conditions were swept). Engines are overlaid.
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
    files = sorted(glob.glob(str(ROOT / "results" / "net" /
                                 f"net_{engine}_*_summary.csv")))
    return files[-1] if files else None


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def main():
    present = [e for e in ("spark", "flink") if latest(e)]
    if not present:
        print("no net-sweep summaries found in results/net/")
        return

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.6))
    have_loss = False

    for eng in present:
        rows = list(csv.DictReader(open(latest(eng))))
        delay_rows = sorted((r for r in rows if r["condition"] == "delay"),
                            key=lambda r: float(r["delay_ms"]))
        if delay_rows:
            d = [float(r["delay_ms"]) for r in delay_rows]
            p95 = [num(r["lat_p95_ms"]) for r in delay_rows]
            thr = [num(r["throughput"]) for r in delay_rows]
            c = COLORS[eng]
            axes[0].plot(d, p95, marker="o", lw=2, color=c, label=eng)
            axes[1].plot(d, thr, marker="s", lw=2, color=c, label=eng)
        if any(r["condition"] == "loss" for r in rows):
            have_loss = True

    axes[0].set_xlabel("Injected link delay (ms)")
    axes[0].set_ylabel("End-to-end latency p95 (ms)")
    axes[0].set_title("(a) Latency vs link delay")
    axes[0].grid(alpha=0.3); axes[0].legend()
    axes[1].set_xlabel("Injected link delay (ms)")
    axes[1].set_ylabel("Throughput (records/s)")
    axes[1].set_title("(b) Throughput vs link delay")
    axes[1].grid(alpha=0.3); axes[1].legend()

    plt.tight_layout()
    plt.savefig(FIG / "eval_net_sensitivity.pdf")
    plt.savefig(FIG / "eval_net_sensitivity.png", dpi=110)
    plt.close()
    print("Saved eval_net_sensitivity.pdf")

    if have_loss:
        fig, ax = plt.subplots(figsize=(5, 3.6))
        for eng in present:
            rows = [r for r in csv.DictReader(open(latest(eng)))
                    if r["condition"] == "loss"]
            rows.sort(key=lambda r: float(r["loss_pct"]))
            if rows:
                ax.plot([float(r["loss_pct"]) for r in rows],
                        [num(r["throughput"]) for r in rows],
                        marker="o", lw=2, color=COLORS[eng], label=eng)
        ax.set_xlabel("Injected packet loss (%)")
        ax.set_ylabel("Throughput (records/s)")
        ax.set_title("Throughput vs packet loss")
        ax.grid(alpha=0.3); ax.legend()
        plt.tight_layout()
        plt.savefig(FIG / "eval_net_loss.pdf")
        plt.savefig(FIG / "eval_net_loss.png", dpi=110)
        plt.close()
        print("Saved eval_net_loss.pdf")


if __name__ == "__main__":
    main()
