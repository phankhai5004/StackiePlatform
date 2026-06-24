"""Network-condition sensitivity viz (transport latency), mirrors streamline Figs 6/8.

Reads the latest results/net/netlat_*_summary.csv (produced by
bench/run_net_latency.sh) and plots the per-message Kafka transport latency
(producer -> broker -> consumer) against injected link delay and packet loss.
Latency spans three orders of magnitude (tens of ms on the LAN to tens of
seconds under impairment), so the y-axis is logarithmic.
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


def num(v):
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


def main():
    files = sorted(glob.glob(str(ROOT / "results" / "net" / "netlat_*_summary.csv")))
    if not files:
        print("no netlat summary in results/net/")
        return
    rows = list(csv.DictReader(open(files[-1])))
    delay = sorted((r for r in rows if r["condition"] == "delay"),
                   key=lambda r: float(r["delay_ms"]))
    loss = sorted((r for r in rows if r["condition"] == "loss"),
                  key=lambda r: float(r["loss_pct"]))

    fig, axes = plt.subplots(1, 2, figsize=(9.5, 3.7))

    if delay:
        d = [float(r["delay_ms"]) for r in delay]
        axes[0].plot(d, [num(r["transport_p50_ms"]) for r in delay],
                     marker="o", lw=2, color="#1f77b4", label="p50")
        axes[0].plot(d, [num(r["transport_p95_ms"]) for r in delay],
                     marker="s", lw=2, color="#E25822", label="p95")
    axes[0].set_yscale("log")
    axes[0].set_xlabel("Injected link delay per broker node (ms)")
    axes[0].set_ylabel("Transport latency (ms, log)")
    axes[0].set_title("(a) Transport latency vs link delay")
    axes[0].grid(alpha=0.3, which="both")
    axes[0].legend()

    if loss:
        x = [float(r["loss_pct"]) for r in loss]
        axes[1].plot(x, [num(r["transport_p50_ms"]) for r in loss],
                     marker="o", lw=2, color="#1f77b4", label="p50")
        axes[1].plot(x, [num(r["transport_p95_ms"]) for r in loss],
                     marker="s", lw=2, color="#E25822", label="p95")
    axes[1].set_yscale("log")
    axes[1].set_xlabel("Injected packet loss per broker node (\\%)")
    axes[1].set_ylabel("Transport latency (ms, log)")
    axes[1].set_title("(b) Transport latency vs packet loss")
    axes[1].grid(alpha=0.3, which="both")
    axes[1].legend()

    plt.tight_layout()
    plt.savefig(FIG / "eval_net_sensitivity.pdf")
    plt.savefig(FIG / "eval_net_sensitivity.png", dpi=110)
    plt.close()
    print(f"Saved eval_net_sensitivity.pdf  (from {Path(files[-1]).name})")
    for r in delay + loss:
        print("  ", r["condition"], r["delay_ms"], r["loss_pct"],
              "p50", r["transport_p50_ms"], "p95", r["transport_p95_ms"])


if __name__ == "__main__":
    main()
