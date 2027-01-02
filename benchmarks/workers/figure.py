"""Render the README latency distributions directly from checked trial records."""
import argparse
import math
from pathlib import Path
from statistics import median

import matplotlib as mpl

mpl.use("Agg")
from matplotlib import pyplot as plt
from matplotlib.font_manager import fontManager
from matplotlib.lines import Line2D
from matplotlib.ticker import StrMethodFormatter

from worker_results import BATCHES, DATA, ROOT, read, samples

INK, MUTED, LINE = "#192937", "#455F71", "#DCE5EA"
SERIES = [("cpu", "#B94214", "o", .17), ("gpu", "#006A86", "D", -.17)]
mpl.rcParams.update({
    "font.family": "DejaVu Sans", "font.size": 10.5, "text.color": INK,
    "axes.axisbelow": True, "axes.spines.top": False, "axes.spines.left": False,
    "axes.spines.right": False, "axes.edgecolor": MUTED, "xtick.color": MUTED,
    "svg.hashsalt": "rustflow-workers-v0126", "svg.fonttype": "path",
})


def plot(data, output, preview, zh=False):
    if zh:
        available = {f.name for f in fontManager.ttflist}
        choices = ("Microsoft YaHei", "Noto Sans CJK SC", "Source Han Sans SC", "Noto Sans SC")
        face = next((name for name in choices if name in available), None)
        if face is None:
            raise ValueError("Install a Simplified Chinese font such as Noto Sans CJK SC")
        mpl.rcParams["font.family"] = ["DejaVu Sans", face]

    def tr(en, cn):
        return cn if zh else en

    fig = plt.figure(figsize=(11.8, 5.3), facecolor="white")
    env = data["environment"]
    labels = {"cpu": env["cpu"].removeprefix("AMD ").split(" 16-Core")[0],
              "gpu": env["gpu"].removeprefix("NVIDIA GeForce ")}
    fig.text(.027, .926, f"rustflow {env['version']}   /   " + tr("Process workers", "Process Worker 实测"),
             weight="bold", fontsize=14)
    legend = [Line2D([], [], linestyle="none", marker=marker, ms=7, color=color,
                     label=f"{worker.upper()}   {labels[worker]}") for worker, color, marker, _ in SERIES]
    fig.legend(handles=legend, ncol=2, frameon=False, loc="center right",
               handletextpad=.18, bbox_to_anchor=(.988, .939), columnspacing=1.55)
    fig.text(.027, .843, tr(f"{data['rounds']} runs per case    ·    Small dots show individual runs. "
                            "Large markers and labels show medians in ms.    ·    Lower is faster.",
                            f"每组 {data['rounds']} 次运行    ·    小点代表单次观测，大号标记和右侧数字表示中位数"
                            "（毫秒）    ·    耗时越低越好"), color=MUTED)
    fig.text(.027, .733, tr("Calls / flow", "每批乘法次数"), weight="bold")
    high = max(row["e2e_ns"] for row in data["rows"] if row["trial"] >= 0) / 1e6
    step = 500 if high <= 3000 else 1000
    limit = math.ceil(high * 1.025 / step) * step
    for x, title, field in [(.136, tr("a   Submission to completion", "a   提交到确认完成"), "e2e_ns"),
                            (.578, tr("b   Matrix multiplication loop", "b   矩阵乘法循环"), "batch_ns")]:
        width = .328
        ax = fig.add_axes([x, .136, width, .553])
        fig.text(x, .733, title, weight="bold", fontsize=11.7)
        fig.text(x + width + .065, .733, "P50", color=MUTED, ha="right", weight="bold")
        ax.set_ylim(-.5, 3.5)
        ax.set_xlim(0, limit)
        ax.set_yticks([])
        ax.set_xticks(range(0, limit + 1, step))
        ax.xaxis.set_major_formatter(StrMethodFormatter("{x:,.0f}"))
        ax.tick_params(axis="x", length=3, pad=6)
        label = (tr("Time per workflow (ms)", "工作流总耗时（毫秒）") if field == "e2e_ns" else
                 tr("Time per batch (ms)", "每批计算耗时（毫秒）"))
        ax.set_xlabel(label, labelpad=7)
        ax.grid(axis="x", color=LINE, linewidth=.7)
        transform = ax.get_yaxis_transform()
        for i, count in enumerate(BATCHES):
            y = 3 - i
            ax.axhline(y + .5, xmin=-.33 if field == "e2e_ns" else 0,
                       xmax=1.35 if field == "e2e_ns" else 1.2, color=LINE, lw=.8, clip_on=False)
            if field == "e2e_ns":
                ax.text(-.20, y, str(count) if count else tr("No-op", "空载"), ha="center", va="center",
                        weight="bold", transform=transform)
            elif count == 0:
                ax.text(.5, y, tr("No matrix calls", "未执行矩阵乘法"), ha="center", va="center", color=MUTED,
                        transform=transform, bbox={"facecolor": "white", "edgecolor": "none", "pad": 4})
                continue
            for worker, color, symbol, shift in SERIES:
                values = samples(data, worker, count, field)
                # Stable vertical offsets separate runs without changing the time coordinate.
                level = y + shift
                points = [level + .215 * (((k * .618034) % 1) - .5) for k in range(len(values))]
                ax.scatter(values, points, s=12, color=color, alpha=.35, linewidth=0, clip_on=False)
                value = median(values)
                ax.plot(value, level, symbol, color=color, ms=7.8, mec="white", mew=1.1,
                        zorder=4, clip_on=False)
                ax.text(1.198, level, f"{value:,.1f}", ha="right", va="center",
                        color=color, weight="bold", transform=transform)
    output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(output, format="svg", metadata={"Date": None, "Title": "Rustflow CPU and GPU worker latency",
                                              "Creator": "benchmarks/workers/figure.py"})
    lines = output.read_text(encoding="utf8").splitlines()
    output.write_text("".join(line.rstrip() + "\n" for line in lines), encoding="utf8", newline="\n")
    if preview:
        fig.savefig(preview, dpi=115)
    plt.close(fig)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, nargs="?", default=DATA)
    parser.add_argument("--zh", action="store_true", help="Chinese labels (requires a Chinese font)")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--preview", type=Path)
    args = parser.parse_args()
    name = "workers-0126-zh.svg" if args.zh else "workers-0126.svg"
    plot(read(args.source), args.output or ROOT / "docs/assets" / name, args.preview, args.zh)
