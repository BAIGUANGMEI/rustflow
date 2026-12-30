"""Pure Python in-process baseline (zero orchestration overhead)."""

from __future__ import annotations

import json
import platform
import time
from concurrent.futures import ThreadPoolExecutor

from workloads import (
    step_aggregate,
    step_enrich,
    step_expensive_transform,
    step_flaky_extract,
    step_ingest,
    step_publish,
    step_validate,
    summarize_latencies,
)


def run_5_step(batch_id: int) -> dict:
    raw = step_ingest(batch_id)
    valid = step_validate(raw)
    enriched = step_enrich(valid)
    agg = step_aggregate(enriched)
    return step_publish(agg)


def run_3_step(batch_id: int) -> dict:
    raw = step_ingest(batch_id)
    valid = step_validate(raw)
    return step_aggregate(step_enrich(valid))


def main() -> None:
    # Warmup
    for i in range(2):
        run_5_step(i)

    seq_lat: list[float] = []
    t_start = time.perf_counter()
    for i in range(20):
        t0 = time.perf_counter()
        run_5_step(100 + i)
        seq_lat.append((time.perf_counter() - t0) * 1000.0)
    seq_elapsed = time.perf_counter() - t_start

    conc_lat: list[float] = []
    t_start = time.perf_counter()
    with ThreadPoolExecutor(max_workers=4) as pool:
        def _job(idx: int) -> float:
            t0 = time.perf_counter()
            run_3_step(200 + idx)
            return (time.perf_counter() - t0) * 1000.0

        conc_lat = list(pool.map(_job, range(24)))
    conc_elapsed = time.perf_counter() - t_start

    retry_lat: list[float] = []
    t_start = time.perf_counter()
    for i in range(10):
        t0 = time.perf_counter()
        attempts: dict[int, int] = {}
        try:
            step_flaky_extract(i, attempts)
        except RuntimeError:
            step_flaky_extract(i, attempts)
        cache: dict[int, str] = {}
        exec_cnt = {"count": 0}
        cache[i] = step_expensive_transform(i, exec_cnt)
        _ = cache[i]
        assert exec_cnt["count"] == 1
        retry_lat.append((time.perf_counter() - t0) * 1000.0)
    retry_elapsed = time.perf_counter() - t_start

    result = {
        "orchestrator": "python_baseline",
        "version": platform.python_version(),
        "mode": "in_process_no_persistence",
        "server_startup_ms": None,
        "server_idle_rss_mb": None,
        "server_peak_rss_mb": None,
        "etl_5_step_sequential": summarize_latencies(seq_lat, seq_elapsed, 5, 20),
        "etl_concurrent_4w": summarize_latencies(conc_lat, conc_elapsed, 4, 24),
        "retry_and_cache": summarize_latencies(retry_lat, retry_elapsed, 3, 10),
    }
    print(json.dumps(result))


if __name__ == "__main__":
    main()
