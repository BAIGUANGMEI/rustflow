"""Validate each run log before computing statistics or drawing figures."""
import argparse
from datetime import datetime, timedelta
import csv
import json
from math import ceil, isclose, isfinite
from pathlib import Path
import statistics as stats

ROOT = Path(__file__).resolve().parents[2]
DATA = ROOT / "docs" / "performance" / "0.6.6-scale"
NAMES = {"rustflow": "rustflow", "windmill": "Windmill", "airflow": "Airflow",
         "prefect": "Prefect", "dagster": "Dagster", "python": "Python"}
VERSIONS = dict(rustflow="0.6.6", windmill="1.924.2", airflow="3.4.1",
                prefect="3.10.0", dagster="1.13.35", python="3.12.16")
SIZES = {1: 20, 4: 76, 16: 240}
ORDER = [(1, 4, 16), (4, 16, 1), (16, 1, 4)]


def require(ok, detail):
    if not ok:
        raise ValueError(detail)


def number(v):
    return type(v) in (int, float) and isfinite(v) and v > 0


def quantile(values, p):
    """Nearest rank on pooled, unrounded per-workflow observations."""
    return sorted(values)[ceil(len(values) * p / 100) - 1]


def validate_waves(engine, waves):
    ref = engine == "python"
    order = [(i, c) for i, levels in enumerate(ORDER, 1) for c in ([1] if ref else levels)]
    require([(r["trial"], r["clients"]) for r in waves] == order, f"{engine} trial schedule")
    previous = None
    for row in waves:
        c, trial = row["clients"], row["trial"]
        key = f"{engine} trial {trial}, c={c}"
        require(row["engine"] == engine and row["records"] == 1000, key)
        require(row["poll_s"] == (None if ref else 0.1), f"{key} polling interval")
        elapsed = row["elapsed_s"]
        require(number(elapsed), f"{key} duration")
        start = datetime.fromisoformat(row["started"])
        require(start.utcoffset() == timedelta(0) and (previous is None or start >= previous), f"{key} timing")
        previous = start + timedelta(seconds=elapsed)
        samples = row["samples"]
        ids = [trial * 10000 + level * 100 + n for level in (SIZES if ref else [c])
               for n in range(SIZES[level])]
        require([sample[0] for sample in samples] == ids, f"{key} batch IDs or count")
        for batch, submit, done in samples:
            require(number(done) and done <= elapsed * 1000 + .001, f"{key} latency {batch}")
            require(submit is None if ref else number(submit) and done >= submit + 99.9,
                    f"{key} submit {batch}")
        require(sum(s[2] for s in samples) <= c * elapsed * 1000 + 1, f"{key} impossible concurrency")
    return datetime.fromisoformat(waves[0]["started"]), previous


def read_all(folder):
    data = {}
    spans = []
    for engine in NAMES:
        waves = [json.loads(s) for s in (folder / f"{engine}.jsonl").read_text().splitlines()]
        start, end = validate_waves(engine, waves)
        spans.append((start, end, engine))
        data[engine] = waves
    spans.sort()
    for (_, end, name), (start, _, other) in zip(spans, spans[1:]):
        require(end <= start, f"overlapping benchmarks: {name}, {other}")
    return data


def group(waves, clients):
    trials = [wave for wave in waves if wave["clients"] == clients]
    rates = [len(row["samples"]) / row["elapsed_s"] for row in trials]
    durations = [sample[2] for row in trials for sample in row["samples"]]
    return rates, durations


def services_by_rate(data):
    """Use the same order in both figures and tables, independent of insertion order."""
    return sorted((e for e in data if e != "python"),
                  key=lambda e: (-stats.median(group(data[e], 16)[0]), e))


def summaries(data):
    for name, waves in data.items():
        for c in ([1] if name == "python" else SIZES):
            rates, latency = group(waves, c)
            yield dict(engine=name, version=VERSIONS[name], clients=c, workflows=len(latency),
                       min_flows_s=round(min(rates), 5), median_flows_s=round(stats.median(rates), 5),
                       max_flows_s=round(max(rates), 5),
                       median_tasks_s="" if name == "python" else round(stats.median(rates)*5, 5),
                       **{f"p{p}_ms": quantile(latency, p) for p in (50, 95, 99)})


def native(folder):
    result = {}
    expected = {
        "scheduler": dict(iterations=100, deployments=10000),
        "burst": dict(iterations=1000, deployments=9000),
        "claims": dict(iterations=10000, concurrency=128, claim_batch=16, pool_size=16),
        "events": dict(iterations=10000),
        "grpc": dict(iterations=1000, concurrency=64, deployments=1000, rules=1000, pool_size=16),
        "backlog": dict(iterations=10000, rules=1000),
    }
    for db in ("sqlite", "postgres"):
        d = json.loads((folder / f"{db}.json").read_text())
        require(d["backend"] == db and d["repeats"] == 3, db)
        require(d["workloads"] == expected, f"{db} workload profile")
        counts = dict(scheduler_cold=1, scheduler_idle=100, scheduler_burst=1000,
                      work_claiming_contention=10000, event_ingest_and_fanout=10000,
                      grpc_end_to_end=1000, backlog_drain=10000)
        require([r["suite"] for r in d["samples"]] == list(counts)*3, f"{db} native suites")
        for row in d["samples"]:
            suite = row["suite"]
            require(row["backend"] == db and row["ops"] == counts[suite], f"{db} {suite} counts")
            count = row["latency_samples"]
            if suite == "work_claiming_contention":
                require(625 <= count <= 10000, f"{db} claim batches")
            else:
                sizes = {"scheduler_burst": 1, "event_ingest_and_fanout": 1000}
                require(count == sizes.get(suite, counts[suite]), f"{db} {suite} samples")
            require(0 < row["p50_ms"] <= row["p95_ms"] <= row["p99_ms"]
                    and number(row["p99_ms"]), f"{db} {suite} percentiles")
            require(number(row["elapsed_ms"]) and isclose(row["ops_per_sec"],
                    row["ops"]*1000/row["elapsed_ms"], rel_tol=1e-6), f"{db} {suite} rate")
            if suite == "grpc_end_to_end":
                require(row["drained_ms"] >= row["elapsed_ms"], f"{db} drain")
            result.setdefault((db, suite), []).append(row)
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data", type=Path, default=DATA)
    p.add_argument("--write", action="store_true", help="regenerate summary.csv")
    args = p.parse_args()
    rows = list(summaries(read_all(args.data)))
    native(args.data)
    target = args.data / "summary.csv"
    if args.write:
        with target.open("w", encoding="utf8", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=rows[0].keys(), lineterminator="\n")
            writer.writeheader()
            writer.writerows(rows)
    with target.open(encoding="utf8", newline="") as stream:
        actual = list(csv.DictReader(stream))
    require(actual == [{k: str(v) for k, v in r.items()} for r in rows], "summary.csv is stale")
    print("Verified 5,040 workflows, 1,008 serial reference batches and 42 native test results")


if __name__ == "__main__":
    main()
