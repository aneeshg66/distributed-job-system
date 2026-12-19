"""Render bench/results.json into the README charts (docs/bench/*.png)."""
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "docs" / "bench"

SURFACE, INK, INK_2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
# Fixed categorical order (validated: CVD separation passes; aqua < 3:1 contrast,
# so every line is direct-labelled and the README carries the numbers as a table).
SERIES = {
    "Attribution (this system)": ("#2a78d6", "o", "This system"),
    "Retry counter, k=3": ("#eb6834", "s", "Retry counter, k=3"),
    "Retry counter, k=5": ("#1baf7a", "^", "Retry counter, k=5"),
}


def chart(sweep: dict, metric: str, title: str, xlabel: str, ylabel: str, filename: str,
          x_fmt=lambda v: v, y_scale: float = 1.0):
    fig, ax = plt.subplots(figsize=(7, 4), dpi=160)
    fig.patch.set_facecolor(SURFACE)
    ax.set_facecolor(SURFACE)
    xs = [x_fmt(r["value"]) for r in sweep["rows"]]
    ends = []
    for name, (color, marker, label) in SERIES.items():
        ys = [r[name][metric] * y_scale for r in sweep["rows"]]
        ax.plot(xs, ys, color=color, linewidth=2, marker=marker, markersize=7,
                markeredgecolor=SURFACE, markeredgewidth=1.5, label=label, zorder=3)
        ends.append([ys[-1], label])
    # Direct labels at the right end; nudge apart when lines end close together.
    span = ax.get_ylim()[1] - ax.get_ylim()[0]
    ends.sort()
    for i in range(1, len(ends)):
        ends[i][0] = max(ends[i][0], ends[i - 1][0] + span * 0.07)
    for y, label in ends:
        ax.annotate(label, (xs[-1], y), xytext=(8, 0), textcoords="offset points",
                    va="center", fontsize=9, color=INK)
    ax.set_title(title, loc="left", fontsize=12, color=INK, pad=12)
    ax.set_xlabel(xlabel, fontsize=9, color=INK_2)
    ax.set_ylabel(ylabel, fontsize=9, color=INK_2)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=INK_2, labelsize=8, length=0)
    ax.set_ylim(bottom=0)
    ax.legend(frameon=False, fontsize=8, loc="upper center", bbox_to_anchor=(0.5, -0.16), ncol=3,
              labelcolor=INK_2)
    fig.subplots_adjust(right=0.78)
    fig.savefig(OUT / filename, facecolor=SURFACE, bbox_inches="tight")
    plt.close(fig)


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    sweeps = json.loads((ROOT / "bench" / "results.json").read_text())["sweeps"]
    chart(sweeps["flaky_rate"], "fleet_crashes_per_poison_job",
          "Fleet crashes each poison job causes before it is stopped",
          "Crash rate of the flaky hosts (3 of 20 hosts flaky)", "Fleet crashes per poison job",
          "fleet_crashes.png", x_fmt=lambda v: f"{v:.0%}")
    chart(sweeps["flaky_hosts"], "innocent_quarantined_per_10k",
          "Innocent jobs wrongly quarantined",
          "Flaky hosts in a fleet of 20 (each kills 30% of its jobs)", "Per 10,000 good jobs",
          "false_quarantines.png")
    chart(sweeps["poison_q"], "poison_recall",
          "Poison jobs caught when they crash only some of the time",
          "Chance a poison input crashes on each attempt", "Poison jobs quarantined (%)",
          "flaky_poison.png", x_fmt=lambda v: f"{v:.0%}", y_scale=100)
    print("wrote", sorted(p.name for p in OUT.glob("*.png")))


if __name__ == "__main__":
    main()
