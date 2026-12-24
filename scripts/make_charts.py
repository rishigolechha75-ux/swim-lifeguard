"""Draw docs/*.png from reports/*.json. Every plotted value comes from the reports."""
from __future__ import annotations

import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
INK, MUTED, GRID = "#1f2328", "#5f6670", "#e4e6e9"
# variant -> (label, colour, line style, marker); a variant looks the same in every figure
STYLE = {
    "lifeguard": ("Lifeguard", "#257de0", "-", "o"),
    "swim": ("SWIM", "#f47230", "-", "s"),
    "swim+lhm": ("SWIM + health multiplier", "#00b894", "-", "^"),
    "swim+dynamic": ("SWIM + dynamic suspicion", "#f2a600", "-", "D"),
    "swim+buddy": ("SWIM + buddy", "#ee7fac", "-", "v"),
    "heartbeat-5s": ("Heartbeat, 5 s timeout", "#5f6670", "-", "P"),
    "heartbeat-9s": ("Heartbeat, 9 s timeout", "#9aa1ab", "--", "X"),
}

plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED, "axes.edgecolor": GRID,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": 0.8, "axes.spines.top": False, "axes.spines.right": False,
    "axes.axisbelow": True, "axes.titlelocation": "left", "axes.titlesize": 11,
})


def load(name: str) -> list:
    return json.loads((ROOT / "reports" / f"{name}.json").read_text())["summary"]


def lines(ax, rows, x, y, variants, positions=None, ci=None):
    for v in variants:
        rs = sorted((r for r in rows if r["variant"] == v), key=lambda r: r[x])
        label, color, ls, marker = STYLE[v]
        xs = [positions[r[x]] if positions else r[x] for r in rs]
        ax.plot(xs, [r[y] for r in rs], ls, color=color, marker=marker, label=label, lw=2, ms=7,
                mec="white", mew=1, clip_on=False, zorder=3)
        if ci:
            ax.vlines(xs, [r[ci][0] for r in rs], [r[ci][1] for r in rs], color=color, lw=1.5,
                      alpha=0.6, zorder=2)


def save(fig, name):
    (ROOT / "docs").mkdir(exist_ok=True)
    fig.savefig(ROOT / "docs" / name, dpi=150, bbox_inches="tight", facecolor="white")
    plt.close(fig)


def legend(fig, ax, ncol):
    handles, labels = ax.get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.02), ncol=ncol,
               frameon=False)


def scaling():
    rows = load("scaling")
    sizes = sorted({r["n"] for r in rows})
    fig, axes = plt.subplots(1, 2, figsize=(10, 3.8))
    for ax, y, title in ((axes[0], "packets_per_node_sec", "Packets sent per node per second"),
                         (axes[1], "first_detect_median_s", "Median time to first detection (s)")):
        lines(ax, rows, "n", y, ("swim", "lifeguard", "heartbeat-5s"))
        ax.set_xscale("log", base=2)
        ax.set_xticks(sizes, [str(n) for n in sizes])
        ax.minorticks_off()
        ax.set_xlabel("cluster size")
        ax.set_title(title)
    axes[0].set_yscale("log")
    axes[0].set_ylim(1, 400)
    axes[0].set_yticks([1, 10, 100], ["1", "10", "100"])
    axes[1].set_ylim(0, 14)
    fig.tight_layout()
    legend(fig, axes[0], 3)
    save(fig, "scaling.png")


def false_positives(name, x, variants, fname, xlabel, title, fmt, ncol):
    rows = load(name)
    xs = sorted({r[x] for r in rows})
    fig, ax = plt.subplots(figsize=(8, 4.2))
    lines(ax, rows, x, "fp_episodes_healthy_per_run", variants,
          positions={v: i for i, v in enumerate(xs)}, ci="fp_episodes_healthy_per_run_ci95")
    ax.set_xticks(range(len(xs)), [fmt(v) for v in xs])
    ax.set_yscale("symlog", linthresh=1)
    ax.set_yticks([0, 1, 10, 100], ["0", "1", "10", "100"])
    ax.set_ylim(0, None)
    ax.set_xlabel(xlabel)
    ax.set_title(title)
    fig.tight_layout()
    legend(fig, ax, ncol)
    save(fig, fname)


def push_pull():
    rows = load("push_pull")
    fig, axes = plt.subplots(1, 2, figsize=(10, 2.8), sharex=True, sharey=True)
    order = ["lifeguard+pushpull", "lifeguard", "swim+pushpull", "swim"]
    names = ["Lifeguard + push-pull", "Lifeguard", "SWIM + push-pull", "SWIM"]
    for ax, sc in zip(axes, ("loss 20%", "slow nodes 2 s")):
        vals = [next(r["stale_views"] for r in rows if r["variant"] == v and r["scenario"] == sc)
                for v in order]
        colors = [STYLE[v.split("+")[0]][1] for v in order]
        ax.barh(range(4), vals, height=0.55, color=colors, zorder=3)
        for i, v in enumerate(vals):
            ax.text(v + 1, i, str(v), va="center", color=INK)
        ax.set_yticks(range(4), names)
        ax.grid(axis="y", visible=False)
        ax.set_title({"loss 20%": "After 20% packet loss",
                      "slow nodes 2 s": "After 4 slow nodes (2 s)"}[sc])
    fig.supxlabel("wrong 'dead' views left after 120 s of clean network (total of 10 runs)",
                  fontsize=10, color=MUTED)
    fig.tight_layout()
    save(fig, "push_pull.png")


def main() -> None:
    scaling()
    false_positives("slow", "delay",
                    ("swim", "swim+buddy", "swim+dynamic", "swim+lhm", "lifeguard"),
                    "slow_nodes.png", "mean extra inbound delay at the 4 slow nodes",
                    "Healthy nodes wrongly declared dead, incidents per 270 s run (log above 1)",
                    lambda v: f"{v:g} s", 3)
    false_positives("loss", "loss", ("swim", "lifeguard", "heartbeat-5s", "heartbeat-9s"),
                    "packet_loss.png", "packet loss",
                    "Healthy nodes wrongly declared dead, incidents per 270 s run (log above 1)",
                    lambda v: f"{v * 100:g}%", 2)
    push_pull()


if __name__ == "__main__":
    main()
