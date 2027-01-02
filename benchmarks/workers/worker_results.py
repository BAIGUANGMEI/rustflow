"""Validate worker data and check the two README tables without CUDA or Docker."""
import argparse
import json
import math
from pathlib import Path
import re
from statistics import median

from workload import BATCHES, SEED, SIZE

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "docs/performance/0.12.6-workers/runs.json"
WORKERS = ("cpu", "gpu")
MARKER = "<!-- workers:v0.12.6 -->"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def validate(data):
    env = data["environment"]
    require(env["side"] == SIZE and env["seed"] == SEED, "matrix settings differ")
    require(env["threads"] == 16 and env["poll_ms"] == 10, "thread or polling settings differ")
    libs = data["backends"]["cpu"]["blas"]
    require(libs and all(lib["num_threads"] == env["threads"] for lib in libs), "BLAS thread limit")
    require(data["backends"]["gpu"]["cublas"] > 0, "missing GPU backend")
    rounds = data["rounds"]
    require(type(rounds) is int and rounds >= 2 and rounds % 2 == 0, "unbalanced trials")
    rows = data["rows"]
    require(len(rows) == data["completed"] == (rounds + 2) * len(BATCHES) * 2, "completion count")
    require(data["remaining_leases"] == 0, "unreleased GPU leases")
    digests = {}
    for i, trial in enumerate(range(-2, rounds)):
        start = 2 * i * len(BATCHES)
        offset = trial % len(BATCHES)
        order = WORKERS if trial % 2 == 0 else WORKERS[::-1]
        batch_order = BATCHES[offset:] + BATCHES[:offset]
        for j, count in enumerate(batch_order):
            for k, worker in enumerate(order):
                row = rows[start + 2 * j + k]
                require((row["trial"], row["worker"], row["count"]) == (trial, worker, count),
                        "unexpected trial, worker or batch position")
                total, batch, sha = row["e2e_ns"], row["batch_ns"], row["sha256"]
                require(type(total) is int and total > 0, "bad completion time")
                if not count:
                    require(batch is None and sha is None, "control cannot include matrix work")
                    continue
                require(type(batch) is int and 0 < batch < total, "bad batch time")
                require(re.fullmatch(r"[a-f0-9]{64}", sha or "") and digests.setdefault(count, sha) == sha,
                        "CPU and GPU outputs must agree on every trial")
    require(len(set(digests.values())) == len(BATCHES) - 1, "expected distinct products")


def samples(data, worker, count, field="e2e_ns"):
    return [row[field] / 1e6 for row in data["rows"] if row["trial"] >= 0
            and row["worker"] == worker and row["count"] == count]


def p95(values):
    return sorted(values)[math.ceil(len(values) * .95) - 1]


def table(data, zh=False):
    lines = []
    for count in BATCHES:
        cells = [str(count) if count else ("空载" if zh else "No-op")]
        for worker in WORKERS:
            flow = samples(data, worker, count)
            cells.append(f"{median(flow):,.1f} / {p95(flow):,.1f}")
        for worker in WORKERS:
            cells.append(f"{median(samples(data, worker, count, 'batch_ns')):,.1f}" if count else "—")
        lines.append("| " + " | ".join(cells) + " |")
    return "\n".join(lines)


def read(source):
    data = json.loads(source.read_text(encoding="utf8"))
    validate(data)
    return data


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", nargs="?", type=Path, default=DATA)
    parser.add_argument("--check", action="store_true", help="check the published v0.12.6 README tables")
    args = parser.parse_args()
    data = read(args.source)
    print(table(data))
    if args.check:
        require(data["environment"]["version"] == "0.12.6" and data["rounds"] == 30, "release or sample count")
        for name in ("README.md", "README.zh-CN.md"):
            text = (ROOT / name).read_text(encoding="utf8")
            require(text.count(MARKER) == 1, f"missing marker in {name}")
            published = text.split(MARKER + "\n\n")[1].split("\n\n")[0].splitlines()[2:]
            require(published == table(data, "zh-CN" in name).splitlines(), f"stale measurements in {name}")
            print("Checked", name)
