"""Generate the two print-ready README figures directly from validated measurements."""
import argparse
import json
from pathlib import Path
import statistics as stats

import matplotlib as mpl
mpl.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.ticker import NullFormatter, NullLocator

import criterion_data
import results

INK = "#192937"
MUTED = "#4C6070"
GRID = "#DDE4E9"
COLORS = {
    "rustflow": "#BC451D", "windmill": "#006B9F", "airflow": "#007861",
    "prefect": "#7253A3", "dagster": "#916200",
}
SYMBOLS = {"rustflow": "o", "windmill": "s", "airflow": "^", "prefect": "D", "dagster": "v"}
DATABASE = {"sqlite": ("SQLite WAL", "#086F85", "o"), "postgres": ("PostgreSQL 17", "#8B428C", "s")}

mpl.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10.5, "text.color": INK, "axes.labelcolor": INK,
    "axes.edgecolor": MUTED, "axes.linewidth": .75, "axes.spines.right": False, "axes.spines.top": False,
    "axes.axisbelow": True, "axes.labelpad": 7, "xtick.color": MUTED, "ytick.color": MUTED,
    "xtick.major.size": 3.5, "ytick.major.size": 3.5, "grid.color": GRID, "grid.linewidth": .65,
    "svg.hashsalt": "rustflow-v066-20270101", "svg.fonttype": "path", "path.simplify": False,
    "figure.facecolor": "white", "axes.facecolor": "white", "legend.frameon": False,
})


def save(fig, output, name, title, preview):
    output.mkdir(exist_ok=True, parents=True)
    svg = output / (name + ".svg")
    fig.savefig(svg, metadata={"Date": None, "Title": title, "Creator": "rustflow benchmarks/scale/figures.py"})
    # Matplotlib pads multiline path coordinates with trailing spaces.
    lines = svg.read_text(encoding="utf8").splitlines()
    svg.write_text("".join(line.rstrip() + "\n" for line in lines), encoding="utf8", newline="\n")
    if preview:
        fig.savefig(output / (name + ".png"), dpi=120)
    plt.close(fig)


def log_ticks(ax, ticks):
    ax.set_xscale("log")
    ax.set_xticks(ticks, labels=[f"{x:g}" for x in ticks])
    ax.xaxis.set_minor_locator(NullLocator())
    ax.xaxis.set_minor_formatter(NullFormatter())
    ax.grid(axis="x")


def heading(fig, x, title, note):
    fig.text(x, .935, title, weight="bold", fontsize=13, va="top")
    fig.text(x, .86, note, fontsize=9.9, color=MUTED, va="top")


def service_figure(data, output, preview):
    engines = results.services_by_rate(data)
    fig = plt.figure(figsize=(11.6, 5.35))
    left = fig.add_axes([.137, .18, .335, .57])
    right = fig.add_axes([.546, .18, .424, .57])
    heading(fig, .025, "a   Workflow throughput", "Median and full range across three trials")
    heading(fig, .542, "b   Time to confirmed completion", "16 clients  ·  720 observations per service")
    left.set_ylim(-.6, len(engines) - .4)
    left.set_yticks([])
    left.spines["left"].set_visible(False)
    left.set_xlabel("Completed workflows per second  (log scale)")
    rates = [v for e in engines for c in results.SIZES for v in results.group(data[e], c)[0]]
    ticks = [.1, .2, .5, 1, 2, 5, 10, 20, 50, 100]
    low, high = min(.4, min(rates)*.82), max(58, max(rates)*1.15)
    log_ticks(left, [x for x in ticks if low <= x <= high])
    left.set_xlim(low, high)
    times = []
    for i, engine in enumerate(engines[::-1]):
        color = COLORS[engine]
        label_axis = left.get_yaxis_transform()
        left.plot(-.31, i, SYMBOLS[engine], color=color, ms=6.5, transform=label_axis, clip_on=False)
        left.text(-.273, i, results.NAMES[engine], transform=label_axis, color=color,
                  fontsize=10.4, weight="bold", va="center")
        for j, c in enumerate(results.SIZES):
            values, ms = results.group(data[engine], c)
            median = stats.median(values)
            left.errorbar(median, i, xerr=[[median-min(values)], [max(values)-median]],
                          fmt="none", color=color, lw=1.4, capsize=4.8, capthick=1.0)
            left.plot(median, i, "o", color=color, ms=7.1, fillstyle=["full", "left", "full"][j],
                      markerfacecoloralt="white", markeredgewidth=1.35, zorder=4,
                      markerfacecolor="white" if j == 0 else color)
            if j == 0:
                first = median
            elif j == 2:
                left.hlines(i, first, median, lw=.95, color=color, alpha=.56, zorder=1)
        seconds = [v / 1000 for v in ms]
        times.extend(seconds)
        # Spread points vertically in a repeatable order without perturbing their measured time.
        offsets = [i + ((n * 113 % 727) - 363) / 1370 for n in range(len(seconds))]
        right.scatter(seconds, offsets, color=color, s=6, alpha=.13, lw=0)
        median, tail = [results.quantile(seconds, p) for p in (50, 95)]
        right.plot([median, median, tail, tail], [i+.115, i, i, i-.115], color=INK, lw=1.15, zorder=3)
        right.plot(median, i+.115, marker="o", ms=6.5, color=INK, mfc="white", mew=1.35, zorder=4)
        right.plot(tail, i-.115, marker="D", ms=5.8, color=INK, mec="white", mew=.7, zorder=4)
        if i:
            left.plot([-.334, 2.485], [i-.5]*2, transform=label_axis, color=GRID,
                      clip_on=False, lw=.6, zorder=0)
            right.axhline(i-.5, color=GRID, lw=.6, zorder=0)
    handles = [Line2D([], [], color=INK, marker="o", ls="", ms=7, fillstyle=fill,
                      markerfacecoloralt="white", label=f"{c} client" + ("s" if c > 1 else ""))
               for c, fill in zip(results.SIZES, ["none", "left", "full"])]
    left.legend(handles=handles, loc="lower center", bbox_to_anchor=(.5, .985), ncol=3,
                handletextpad=.15, columnspacing=.8, borderpad=.25, fontsize=9.2)
    right.set_ylim(left.get_ylim())
    right.spines["left"].set_visible(False)
    right.set_yticks([])
    right.legend(handles=[Line2D([], [], marker="o", color=MUTED, ls="", ms=4, label="Workflow"),
                          Line2D([], [], marker="o", color=INK, ls="", mfc="white", ms=6.5, label="P50"),
                          Line2D([], [], marker="D", color=INK, ls="", ms=5.7, label="P95")],
                 ncol=3, loc="lower center", bbox_to_anchor=(.5, .985), handletextpad=.2,
                 columnspacing=1.4, borderpad=.25, fontsize=9.2)
    right.set_xlabel("Elapsed time in seconds  (log scale)")
    lo = min(.2, min(times)*.92)
    hi = max(10, max(times)*1.1)
    log_ticks(right, [x for x in [.1, .2, .5, 1, 2, 5, 10, 20, 50, 100] if lo <= x <= hi])
    right.set_xlim(lo, hi)
    save(fig, output, "order-etl-066", "Order ETL throughput and empirical completion times", preview)


# Median wall time for fixed amounts of work. The server drain is cumulative.
NATIVE = [
    ("scheduler_cold", "Load 10,000 schedules", "elapsed_ms"),
    ("scheduler_burst", "Schedule 1,000 due runs", "elapsed_ms"),
    ("work_claiming_contention", "Claim 10,000 runs", "elapsed_ms"),
    ("event_ingest_and_fanout", "Publish 10,000 events", "elapsed_ms"),
    ("grpc_end_to_end", "Finish 1,000 gRPC flows", "elapsed_ms"),
    ("grpc_end_to_end", "Same flows through drain", "drained_ms"),
    ("backlog_drain", "Drain 10,000 events", "elapsed_ms"),
]


def native_figure(native, output, preview):
    fig = plt.figure(figsize=(11.6, 5.25))
    ax = fig.add_axes([.296, .174, .422, .65])
    positions = range(len(NATIVE)-1, -1, -1)
    ax.set_yticks(positions, labels=[label for _, label, _ in NATIVE])
    ax.tick_params(axis="y", length=0, pad=12, colors=INK, labelsize=10.7)
    ax.set_ylim(-.55, len(NATIVE)-.45)
    ax.spines["left"].set_visible(False)
    ax.set_xlabel("Wall time in seconds  (log scale, lower is faster)")
    fig.text(.026, .92, "rustflow 0.6.6   /   Fixed workloads", fontsize=13.0, weight="bold")
    fig.text(.026, .865, "Each point shows the median of three trials. Whiskers show the full range.",
             fontsize=10, color=MUTED)
    transform = ax.get_yaxis_transform()
    values = []
    for j, (db, (label, color, marker)) in enumerate(DATABASE.items()):
        x = 1.19+j*.30
        ax.text(x, 1.06, label, transform=ax.transAxes, color=color, weight="bold", ha="center")
        ax.plot(x, 1.012, marker, color=color, ms=6.7, transform=ax.transAxes, clip_on=False)
        for pos, (name, _, field) in zip(positions, NATIVE):
            points = [row[field]/1000 for row in native[db, name]]
            values.extend(points)
            midpoint = stats.median(points)
            ax.errorbar(midpoint, pos + .105*(1-2*j),
                        xerr=[[midpoint-min(points)], [max(points)-midpoint]],
                        fmt=marker, color=color, ms=6.3, lw=1.2, capsize=3.3, capthick=1.1)
            ax.text(x, pos, f"{midpoint:.3f}", transform=transform, ha="center", va="center",
                    fontfamily="DejaVu Sans Mono", fontsize=10.7)
    for y in range(len(NATIVE)-1):
        ax.plot([-.63, 1.61], [y+.5]*2, transform=transform, color=GRID, lw=.7,
                clip_on=False, zorder=0)
    lo, hi = min(.042, min(values)*.8), max(24, max(values)*1.2)
    log_ticks(ax, [x for x in [.02, .05, .1, .2, .5, 1, 2, 5, 10, 20, 50] if lo <= x <= hi])
    ax.set_xlim(lo, hi)
    save(fig, output, "storage-stress-066", "Wall time to finish fixed rustflow workloads", preview)


def hotpath_figure(data, output, preview):
    criterion_data.validate(data)
    fig = plt.figure(figsize=(11.6, 5.45))
    heading(fig, .022, "a   State transitions", "Five rule paths  ·  time per evaluation")
    heading(fig, .505, "b   Schedule evaluation", "Occurrence count or latest match  ·  time per query")
    for prefix, unit, scale, color, box in (
        ("pipeline", "ns", 1, "#006C86", [.168, .205, .28, .553]),
        ("schedule", "µs", 1000, "#994121", [.688, .205, .285, .553]),
    ):
        ax = fig.add_axes(box)
        names = sorted((name for name in data if name.startswith(prefix + "/")),
                       key=lambda name: data[name]["mean_ns"], reverse=True)
        ax.set_yticks(range(len(names)), labels=[criterion_data.LABELS[name] for name in names])
        ax.set_ylim(-.55, len(names)-.45)
        ax.tick_params(axis="y", length=0, pad=7, colors=INK, labelsize=9.6)
        ax.spines["left"].set_visible(False)
        all_times = []
        for i, name in enumerate(names):
            row = data[name]
            values = [v / n / scale for v, n in zip(row["time_ns"], row["iterations"])]
            all_times.extend(values)
            # Fixed jitter orders samples by collection index and never changes the time coordinate.
            ax.scatter(values, [i + ((j*37 % 101) - 50) / 230 for j in range(len(values))],
                       s=7, color=color, lw=0, alpha=.22)
            mean = row["mean_ns"]/scale
            lo, hi = [v/scale for v in row["mean_ci95_ns"]]
            ax.errorbar(mean, i, xerr=[[mean-lo], [hi-mean]], fmt="o", ms=4.1,
                        mfc="white", mec=INK, ecolor=INK, mew=1.0, capsize=4, lw=1.1)
        lo = min(min(all_times)*.85, 97 if prefix == "pipeline" else .19)
        hi = max(all_times)*1.18
        ticks = [p * 10.0**k for k in range(-3, 8) for p in (1, 2, 5) if lo <= p * 10.0**k <= hi]
        if prefix == "pipeline" and 75 < lo < 100 and 400 <= hi < 500:
            ticks = [100, 150, 200, 300, 400]
        elif len(ticks) < 3:
            ticks = [p * 10.0**k for k in range(-3, 8) for p in range(1, 10) if lo <= p * 10.0**k <= hi]
        log_ticks(ax, ticks[::2] if len(ticks)>7 else ticks)
        ax.set_xlim(lo, hi)
        ax.set_xlabel(f"Time ({unit}, log scale)")
    fig.text(.5, .04, "Dots show 100 samples per case. Open circles and whiskers show the mean and its 95% bootstrap interval.",
             ha="center", fontsize=9.6, color=MUTED)
    save(fig, output, "hotpaths-066", "Criterion samples and mean confidence intervals", preview)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=results.DATA)
    parser.add_argument("--output", type=Path, default=results.ROOT / "docs/assets")
    parser.add_argument("--preview", action="store_true", help="also write PNG review copies")
    args = parser.parse_args()
    service_figure(results.read_all(args.data), args.output, args.preview)
    native_figure(results.native(args.data), args.output, args.preview)
    hotpath_figure(json.loads((args.data / "criterion.json").read_text()), args.output, args.preview)
