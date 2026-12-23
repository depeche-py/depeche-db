"""
Draws the charts for README.md from the JSON files in `results/`.

    pip install matplotlib
    python load_test/plot.py
"""

import argparse
import json
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

HERE = Path(__file__).resolve().parent
STORED, MERGED = "#f47230", "#257de0"
INK, MUTED, GRID = "#191919", "#666666", "#e6e6e6"
STACKS = {
    "old-overload": "Old code, overloaded",
    "new-overload": "New code, same limits",
    "new-starved": "New code, half the CPU",
    "old-control": "Old code, enough CPU",
}

plt.rcParams.update(
    {
        "font.family": "sans-serif",
        "font.size": 11,
        "text.color": INK,
        "axes.edgecolor": GRID,
        "axes.labelcolor": MUTED,
        "axes.spines.top": False,
        "axes.spines.right": False,
        "axes.axisbelow": True,
        "xtick.color": MUTED,
        "ytick.color": MUTED,
        "grid.color": GRID,
        "svg.hashsalt": "depeche",
    }
)


def heading(fig, title: str, subtitle: str) -> None:
    height = fig.get_figheight()
    fig.text(0.02, 1 - 0.32 / height, title, fontsize=15, weight="bold")
    fig.text(0.02, 1 - 0.60 / height, subtitle, fontsize=11, color=MUTED)


def hours(result: dict) -> list:
    return [row["seconds"] / result["hour_seconds"] for row in result["samples"]]


def series(result: dict, key: str, stream: str = "all_events") -> list:
    return [row[stream][key] for row in result["samples"]]


def shade_overload(ax, result: dict) -> None:
    start = result["warmup_seconds"] / result["hour_seconds"]
    end = start + result["overload_seconds"] / result["hour_seconds"]
    ax.axvspan(start, end, color="#f4f4f4", zorder=0, linewidth=0)


def stored_vs_merged(results: dict):
    fig, axes = plt.subplots(2, 2, figsize=(10, 7.6), sharex=True, sharey=True)
    heading(
        fig,
        "Only the old code never catches up",
        "Messages in all_events. The gap between the lines is the backlog. "
        "Grey area: overload.",
    )
    for ax, (name, title) in zip(axes.flat, STACKS.items()):
        result = results[name]
        x = hours(result)
        stored = [value / 1000 for value in series(result, "stored")]
        merged = [value / 1000 for value in series(result, "merged")]
        shade_overload(ax, result)
        ax.plot(x, stored, color=STORED, linewidth=2, label="Stored")
        ax.plot(x, merged, color=MERGED, linewidth=2, label="Merged")
        lost = result["final"]["all_events"]["lost"]
        ax.set_title(title, loc="left", fontsize=12, weight="bold")
        ax.text(
            *(0.03, 0.92, f"{lost:,} messages lost" if lost else "Nothing lost"),
            transform=ax.transAxes,
            va="top",
        )
        ax.grid(axis="y")
        ax.set_ylim(bottom=0)
        ax.set_xlim(left=0)
        ax.tick_params(length=0)
    for ax in axes[:, 0]:
        ax.set_ylabel("Messages (thousands)")
    for ax in axes[1]:
        ax.set_xlabel("Simulated hours")
    handles, labels = axes[0][0].get_legend_handles_labels()
    fig.legend(
        handles, labels, loc="upper left", bbox_to_anchor=(0.01, 0.905), ncols=2,
        frameon=False,
    )  # fmt: skip
    fig.subplots_adjust(0.08, 0.075, 0.98, 0.82, wspace=0.08, hspace=0.2)
    return fig


def bars(ax, values: list, labels: list) -> None:
    positions = list(range(len(values)))[::-1]
    ax.barh(positions, values, height=0.42, color=MERGED)
    for y, value, label in zip(positions, values, labels):
        ax.annotate(
            *(label, (value, y)),
            xytext=(6, 0),
            textcoords="offset points",
            va="center",
        )
    ax.set_yticks(positions, list(STACKS.values()), color=INK)
    ax.tick_params(length=0)
    ax.spines["bottom"].set_visible(False)
    ax.grid(axis="x")


def head_ahead(results: dict):
    fig, ax = plt.subplots(figsize=(10, 3.9))
    heading(
        fig,
        "Only in the old code does the head run past the lookback",
        "How far the head got ahead of messages which were merged later "
        "(all_events, simulated minutes)",
    )
    values, labels = [], []
    for name in STACKS:
        result = results[name]
        seconds = result["final"]["all_events"]["head_ahead_seconds"]
        values.append(seconds / result["hour_seconds"] * 60)
        labels.append(f"{values[-1]:.0f} min")
    bars(ax, values, labels)
    ax.axvline(60, color=INK, linewidth=1.5, linestyle=(0, (4, 3)))
    ax.annotate(
        *("Lookback: 60 min", (60, 1)),
        xycoords=("data", "axes fraction"),
        xytext=(0, 4),
        textcoords="offset points",
        ha="center",
    )
    ax.set_xlim(0, max(max(values) * 1.15, 75))
    fig.subplots_adjust(0.22, 0.09, 0.97, 0.72)
    return fig


def backlog(results: dict):
    fig, ax = plt.subplots(figsize=(10, 4.4))
    heading(
        fig,
        "The new code survives a backlog far beyond the lookback",
        "Age of the oldest message which was not merged yet "
        "(all_events, new code with half the CPU)",
    )
    result = results["new-starved"]
    hour = result["hour_seconds"]
    x = hours(result)
    y = [value / hour for value in series(result, "oldest_unmerged_seconds")]
    shade_overload(ax, result)
    ax.plot(x, y, color=MERGED, linewidth=2)
    peak = max(range(len(y)), key=y.__getitem__)
    ax.plot(x[peak], y[peak], "o", color=MERGED, markersize=8)
    ax.annotate(
        *(f"Peak: {y[peak]:.1f} hours", (x[peak], y[peak])),
        xytext=(0, 9),
        textcoords="offset points",
        ha="center",
    )
    ax.axhline(1, color=INK, linewidth=1.5, linestyle=(0, (4, 3)))
    ax.annotate(
        *("Lookback: 1 hour", (0.995, 1)),
        xycoords=("axes fraction", "data"),
        xytext=(0, 5),
        textcoords="offset points",
        ha="right",
    )
    ax.text(0.7, y[peak] * 1.13, "Overload", color=MUTED, va="center")
    ax.set(xlabel="Simulated hours", ylabel="Age (simulated hours)")
    ax.set_xlim(left=0)
    ax.set_ylim(0, y[peak] * 1.22)
    ax.tick_params(length=0)
    ax.grid(axis="y")
    fig.subplots_adjust(0.08, 0.13, 0.98, 0.8)
    return fig


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--charts", type=Path, default=HERE / "charts")
    parser.add_argument("--format", default="svg", choices=["svg", "png"])
    args = parser.parse_args()
    args.charts.mkdir(parents=True, exist_ok=True)
    results = {
        name: json.loads((args.results / f"{name}.json").read_text()) for name in STACKS
    }
    for name, draw in (
        ("stored-vs-merged", stored_vs_merged),
        ("head-ahead", head_ahead),
        ("backlog", backlog),
    ):
        fig = draw(results)
        metadata = {"Date": None} if args.format == "svg" else None
        path = args.charts / f"{name}.{args.format}"
        fig.savefig(path, facecolor="white", dpi=110, metadata=metadata)
        plt.close(fig)
        if args.format == "svg":
            # matplotlib writes trailing spaces, which the pre-commit hook rejects
            lines = path.read_text().splitlines()
            path.write_text("\n".join(line.rstrip() for line in lines) + "\n")
        print(path)


if __name__ == "__main__":
    main()
