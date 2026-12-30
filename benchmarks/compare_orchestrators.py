"""Runs isolated real-business benchmarks across Python baseline, rustflow, Prefect 3, and Dagster."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent


def run_runner(python_exe: str, script_name: str, extra_args: list[str] | None = None) -> dict[str, Any]:
    cmd = [python_exe, str(HERE / script_name)] + (extra_args or [])
    proc = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        raise RuntimeError(
            f"{script_name} failed (exit={proc.returncode}):\nSTDOUT:\n{proc.stdout}\nSTDERR:\n{proc.stderr}"
        )
    # Grab last non-empty line in case libraries emit warnings/banners on stdout.
    lines = [line.strip() for line in proc.stdout.splitlines() if line.strip()]
    for line in reversed(lines):
        if line.startswith("{") and line.endswith("}"):
            return json.loads(line)
    raise RuntimeError(f"Could not locate JSON output from {script_name}:\n{proc.stdout}")


def render_markdown(results: list[dict[str, Any]]) -> str:
    out: list[str] = []
    out.append("### Real-Business Workload Comparison")
    out.append("")
    out.append("| Orchestrator | Version | Execution Mode | Cold Start (ms) | Idle RSS (MB) | Peak RSS (MB) |")
    out.append("| --- | --- | --- | ---: | ---: | ---: |")
    for r in results:
        cs = f"{r['server_startup_ms']:.1f}" if r["server_startup_ms"] is not None else "—"
        ir = f"{r['server_idle_rss_mb']:.1f}" if r["server_idle_rss_mb"] is not None else "—"
        pr = f"{r['server_peak_rss_mb']:.1f}" if r["server_peak_rss_mb"] is not None else "—"
        out.append(f"| `{r['orchestrator']}` | `{r['version']}` | `{r['mode']}` | {cs} | {ir} | {pr} |")

    for key, title in (
        ("etl_5_step_sequential", "Workload 1: 5-Step Sequential Order ETL (20 flows, 500 JSON orders/run)"),
        ("etl_concurrent_4w", "Workload 2: 4-Worker Concurrent 4-Step ETL (24 flows)"),
        ("retry_and_cache", "Workload 3: Retry (1 fail -> succeed) & Cache Recovery (10 iterations)"),
    ):
        out.append("")
        out.append(f"#### {title}")
        out.append("")
        out.append("| Orchestrator | Succeeded / Failed | Flows/s | Tasks/s | p50 (ms) | p95 (ms) | p99 (ms) |")
        out.append("| --- | ---: | ---: | ---: | ---: | ---: | ---: |")
        for r in results:
            m = r[key]
            out.append(
                f"| `{r['orchestrator']}` | {m['succeeded']} / {m['failed']} | "
                f"{m['flows_per_sec']:.2f} | {m['tasks_per_sec']:.2f} | "
                f"{m['p50_ms']:.2f} | {m['p95_ms']:.2f} | {m['p99_ms']:.2f} |"
            )
    return "\n".join(out) + "\n"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--baseline-python", default=sys.executable)
    parser.add_argument("--rustflow-python", required=True)
    parser.add_argument("--prefect-python", required=True)
    parser.add_argument("--dagster-python", required=True)
    parser.add_argument("--rustflow-bin", required=True)
    parser.add_argument("--output-json", required=True)
    args = parser.parse_args()

    results = [
        run_runner(args.baseline_python, "runner_baseline.py"),
        run_runner(args.rustflow_python, "runner_rustflow.py", ["--rustflow-bin", args.rustflow_bin]),
        run_runner(args.prefect_python, "runner_prefect.py"),
        run_runner(args.dagster_python, "runner_dagster.py"),
    ]

    out_path = Path(args.output_json)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(results, indent=2), encoding="utf-8")
    print(render_markdown(results))


if __name__ == "__main__":
    main()
