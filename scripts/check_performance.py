"""Run rustflow-bench on disposable databases, checking every suite's counts.

Python 3.11+. --postgres starts a loopback-only container using a locally
cached postgres:17-alpine image. No existing database URL is used.
"""

import argparse
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import secrets
import statistics
import subprocess
import sys

from test_delivery_recovery import container, docker, eventually


def workloads(stress):
    return {
        "scheduler": dict(iterations=100, deployments=10000) if stress else dict(iterations=6, deployments=40),
        "burst": dict(iterations=1000, deployments=9000) if stress else dict(iterations=8, deployments=32),
        "claims": dict(iterations=10000, concurrency=128, claim_batch=16, pool_size=16) if stress
        else dict(iterations=100, concurrency=8, claim_batch=4, pool_size=4),
        "events": dict(iterations=10000 if stress else 100),
        "grpc": dict(iterations=1000, concurrency=64, deployments=1000, rules=1000, pool_size=16) if stress
        else dict(iterations=10, concurrency=2, deployments=10, rules=10),
        "backlog": dict(iterations=10000, rules=1000) if stress else dict(iterations=100, rules=10),
    }


SUITES = {
    "scheduler": ["scheduler_cold", "scheduler_idle"],
    "burst": ["scheduler_burst"],
    "claims": ["work_claiming_contention"],
    "events": ["event_ingest_and_fanout"],
    "grpc": ["grpc_end_to_end"],
    "backlog": ["backlog_drain"],
}


def validate(rows, backend, suite, spec):
    if [r["suite"] for r in rows] != SUITES[suite]:
        raise ValueError(f"unrecognized output for {suite}")
    for row in rows:
        n = 1 if row["suite"] == "scheduler_cold" else spec["iterations"]
        count = row["latency_samples"]
        if row["backend"] != backend or row["ops"] != n or not 0 < count <= n:
            raise ValueError(f"wrong backend, operation or sample count for {suite}")
        expected = (n + 9) // 10 if suite == "events" else 1 if suite == "burst" else n
        if suite == "claims":
            if count * spec["claim_batch"] < n:
                raise ValueError("insufficient successful claims")
        elif count != expected:
            raise ValueError(f"expected {expected} samples for {suite}")
        fields = ["ops_per_sec", "elapsed_ms", "p50_ms", "p95_ms", "p99_ms"]
        if suite == "grpc":
            fields.append("drained_ms")
            if row["drained_ms"] < row["elapsed_ms"]:
                raise ValueError("drain ended before clients finished")
        if not all(math.isfinite(row[k]) and row[k] > 0 for k in fields):
            raise ValueError(f"invalid timing for {suite}")
        if not row["p50_ms"] <= row["p95_ms"] <= row["p99_ms"]:
            raise ValueError(f"unordered percentiles for {suite}")


def run(args, stack):
    env = {k: v for k, v in os.environ.items() if not k.upper().startswith("RUSTFLOW_")}
    backend = "postgres" if args.postgres else "sqlite"
    if args.postgres:
        password = secrets.token_hex(16)
        pg, address = container(stack, "postgres:17-alpine", 5432, ["-e", "POSTGRES_PASSWORD=" + password])

        def ready():
            return subprocess.run(["docker", "exec", pg, "pg_isready", "-h", "127.0.0.1", "-U", "postgres"],
                                  timeout=6, stdout=subprocess.DEVNULL).returncode == 0

        eventually("PostgreSQL 17 ready", ready)

    specs = workloads(args.profile == "stress")
    runs = []
    for rep in range(args.repeat):
        for suite, spec in specs.items():
            if args.postgres:
                db = f"perf_{rep}_{suite}"
                docker("exec", pg, "createdb", "-U", "postgres", db)
                env["RUSTFLOW_BENCH_POSTGRES_URL"] = f"postgres://postgres:{password}@{address}/{db}"
            cmd = [str(args.binary), "--format", "json", "--suite", suite]
            for key, value in spec.items():
                cmd.extend(["--" + key.replace("_", "-"), str(value)])
            proc = subprocess.run(cmd, capture_output=True, text=True, timeout=900, env=env)
            if proc.returncode:
                detail = proc.stderr[-1200:]
                if args.postgres:
                    detail = detail.replace(password, "***")
                raise RuntimeError(f"benchmark {suite} failed {detail}")
            rows = json.loads(proc.stdout)
            validate(rows, backend, suite, spec)
            runs.extend(rows)
            for r in rows:
                print(f"{rep+1} {r['suite']} {r['ops']} ops, {r['ops_per_sec']:.1f}/s, "
                      f"{r['elapsed_ms']:.2f} ms total, p95 {r['p95_ms']:.2f} ms", flush=True)
    return dict(backend=backend, workloads=specs, repeats=args.repeat, samples=runs)


def compare(report, baseline, tolerance):
    if (report["workloads"], report["backend"]) != (baseline["workloads"], baseline["backend"]):
        raise ValueError("comparison requires the same workload and storage backend")
    failures = []
    for suite in (item for names in SUITES.values() for item in names):
        fields = ["elapsed_ms"]
        if suite == "grpc_end_to_end":
            fields.append("drained_ms")
        for field in fields:
            def aggregate(data):
                samples = [r[field] for r in data["samples"] if r["suite"] == suite]
                if len(samples) != data["repeats"] or not all(math.isfinite(x) and x > 0 for x in samples):
                    raise ValueError(f"missing or invalid samples for {suite}")
                return statistics.median(samples)
            old, new = aggregate(baseline), aggregate(report)
            if new > old * (1 + tolerance):
                failures.append(f"{suite} {field} median {old:.2f} -> {new:.2f}")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--postgres", action="store_true")
    parser.add_argument("--profile", choices=("smoke", "stress"), default="smoke")
    parser.add_argument("--repeat", type=int, default=1)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--max-slowdown", type=float, help="Allowed fractional increase in median elapsed time")
    args = parser.parse_args()
    args.binary = args.binary.resolve(strict=True)
    if not 1 <= args.repeat <= 20:
        parser.error("--repeat must be between 1 and 20")
    if (args.baseline is None) != (args.max_slowdown is None):
        parser.error("provide --baseline and --max-slowdown together")
    if args.baseline:
        if args.output.resolve() == args.baseline.resolve():
            parser.error("save the new measurements separately from the baseline")
        if not math.isfinite(args.max_slowdown) or args.max_slowdown < 0:
            parser.error("invalid slowdown tolerance")
        baseline = json.loads(args.baseline.read_text(encoding="utf-8"))
    with ExitStack() as stack:
        report = run(args, stack)
    args.output.write_text(json.dumps(report, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    if args.baseline:
        failures = compare(report, baseline, args.max_slowdown)
        if failures:
            sys.exit("Performance regressions\n" + "\n".join(failures))


if __name__ == "__main__":
    main()
