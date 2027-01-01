"""Extract Criterion's mean and bootstrap interval alongside all raw samples."""
import argparse
import json
import math
from pathlib import Path
import statistics as stats

from results import number, require

LABELS = {
    "pipeline/accept_pending_to_running": "Start task",
    "pipeline/cache_hit_short_circuit": "Cache hit",
    "pipeline/retry_policy_reject": "Retry policy",
    "pipeline/parent_cancelled_abort": "Parent cancelling",
    "pipeline/concurrency_gate_exhausted": "No slots left",
    "schedule/cron_utc_20_runs": "UTC cron · 20",
    "schedule/cron_asia_shanghai_7_runs": "Shanghai cron · 7",
    "schedule/interval_anchored_20_runs": "Fixed interval · 20",
    "schedule/rrule_20_runs": "RRULE · 20",
    "schedule/rrule_six_years_20_runs": "UTC history · 20",
    "schedule/rrule_six_years_latest": "UTC history · latest",
    "schedule/rrule_local_six_years_20_runs": "Berlin history · 20",
    "schedule/rrule_local_six_years_latest": "Berlin history · latest",
}


def validate(data):
    require(data.keys() == LABELS.keys(), "incorrect Criterion suite")
    for name, row in data.items():
        n, t = row["iterations"], row["time_ns"]
        require(len(n) == len(t) == 100 and all(number(x) for x in n + t), name)
        avg = stats.mean(duration / count for duration, count in zip(t, n))
        lo, hi = row["mean_ci95_ns"]
        require(0 < lo <= row["mean_ns"] <= hi and math.isfinite(hi), f"{name} interval")
        require(math.isclose(avg, row["mean_ns"], rel_tol=1e-8), f"{name} mean")


def collect(folder):
    data = {}
    for bench in sorted(folder.glob("**/new/benchmark.json")):
        def read(name):
            return json.loads(bench.with_name(name + ".json").read_text())
        name = read("benchmark")["full_id"]
        require(name not in data, f"duplicate {name}")
        sample = read("sample")
        estimate = read("estimates")["mean"]
        ci = estimate["confidence_interval"]
        require(ci["confidence_level"] == .95, f"{name} confidence")
        data[name] = {"mean_ns": estimate["point_estimate"],
                      "mean_ci95_ns": [ci["lower_bound"], ci["upper_bound"]],
                      "iterations": sample["iters"], "time_ns": sample["times"]}
    validate(data)
    return data


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("criterion_home", type=Path)
    p.add_argument("--output", type=Path, required=True)
    args = p.parse_args()
    rows = collect(args.criterion_home)
    with args.output.open("x", encoding="utf8", newline="\n") as out:
        for i, (name, row) in enumerate(rows.items()):
            out.write(("{\n" if i == 0 else ",\n") + "  " + json.dumps(name) + ": " + json.dumps(row))
        out.write("\n}\n")
