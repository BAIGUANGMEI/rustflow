"""Benchmark runner for Prefect 3 (live dedicated `uvicorn prefect.server.api.server:create_app` + SQLite over loopback HTTP)."""

from __future__ import annotations

import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import psutil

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


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def process_tree_rss_mb(pid: int) -> float:
    try:
        proc = psutil.Process(pid)
        total = proc.memory_info().rss
        for child in proc.children(recursive=True):
            try:
                total += child.memory_info().rss
            except psutil.Error:
                pass
        return total / (1024.0 * 1024.0)
    except psutil.Error:
        return 0.0


def kill_process_tree(pid: int) -> None:
    if os.name == "nt":
        subprocess.run(
            ["taskkill", "/F", "/T", "/PID", str(pid)],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )
        return
    try:
        parent = psutil.Process(pid)
        children = parent.children(recursive=True)
        for c in children:
            try:
                c.terminate()
            except psutil.Error:
                pass
        parent.terminate()
        _, alive = psutil.wait_procs(children + [parent], timeout=8)
        for p in alive:
            try:
                p.kill()
            except psutil.Error:
                pass
    except psutil.Error:
        pass


def main() -> None:
    port = free_port()
    api_url = f"http://127.0.0.1:{port}/api"

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        prefect_home = Path(tmp) / "prefect_home"
        prefect_home.mkdir(parents=True, exist_ok=True)
        db_path = Path(tmp) / "prefect.db"
        db_url = f"sqlite+aiosqlite:///{str(db_path).replace(os.sep, '/')}"

        # Set ALL env vars BEFORE importing prefect so every thread inherits the dedicated server URL
        # and Prefect is forbidden from spawning ephemeral temporary servers.
        os.environ["PREFECT_HOME"] = str(prefect_home)
        os.environ["PREFECT_API_DATABASE_CONNECTION_URL"] = db_url
        os.environ["PREFECT_API_URL"] = api_url
        os.environ["PREFECT_SERVER_EPHEMERAL_ENABLED"] = "false"
        os.environ["PREFECT_LOGGING_TO_API_ENABLED"] = "true"
        os.environ["PREFECT_SERVER_ANALYTICS_ENABLED"] = "false"
        os.environ["PREFECT_LOGGING_LEVEL"] = "ERROR"
        os.environ["PREFECT_UI_ENABLED"] = "true"
        os.environ["NO_PROXY"] = "127.0.0.1,localhost"

        env = os.environ.copy()

        t_boot = time.perf_counter()
        proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "--factory",
                "prefect.server.api.server:create_app",
                "--host",
                "127.0.0.1",
                "--port",
                str(port),
                "--log-level",
                "error",
                "--lifespan",
                "on",
            ],
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            close_fds=True,
        )
        peak_rss = 0.0
        stop_monitor = threading.Event()

        def _monitor_rss() -> None:
            nonlocal peak_rss
            while not stop_monitor.is_set():
                peak_rss = max(peak_rss, process_tree_rss_mb(proc.pid))
                time.sleep(0.1)

        try:
            opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))
            deadline = time.time() + 60.0
            while time.time() < deadline:
                try:
                    with opener.open(f"{api_url}/health", timeout=2) as resp:
                        if resp.status == 200:
                            break
                except Exception:
                    time.sleep(0.1)
            else:
                raise RuntimeError("Prefect server failed to become ready within 60s")

            startup_ms = (time.perf_counter() - t_boot) * 1000.0
            idle_rss = process_tree_rss_mb(proc.pid)
            peak_rss = idle_rss
            mon_thread = threading.Thread(target=_monitor_rss, daemon=True)
            mon_thread.start()

            import prefect
            from prefect import flow, get_run_logger, task
            from prefect.cache_policies import INPUTS

            @task(name="ingest")
            def t_ingest(batch_id: int) -> str:
                get_run_logger().info(f"ingest batch {batch_id}")
                return step_ingest(batch_id)

            @task(name="validate")
            def t_validate(raw: str) -> list[dict]:
                get_run_logger().info("validate orders")
                return step_validate(raw)

            @task(name="enrich")
            def t_enrich(orders: list[dict]) -> list[dict]:
                get_run_logger().info(f"enrich {len(orders)} orders")
                return step_enrich(orders)

            @task(name="aggregate")
            def t_aggregate(orders: list[dict]) -> dict:
                get_run_logger().info("aggregate summary")
                return step_aggregate(orders)

            @task(name="publish")
            def t_publish(summary: dict) -> dict:
                get_run_logger().info(f"publish {summary['order_count']} orders")
                return step_publish(summary)

            @flow(name="etl-5-step", log_prints=False)
            def etl_5_step(batch_id: int) -> dict:
                raw = t_ingest(batch_id)
                valid = t_validate(raw)
                enriched = t_enrich(valid)
                agg = t_aggregate(enriched)
                return t_publish(agg)

            @flow(name="etl-3-step", log_prints=False)
            def etl_3_step(batch_id: int) -> dict:
                raw = t_ingest(batch_id)
                valid = t_validate(raw)
                return t_aggregate(t_enrich(valid))

            # Warmup
            for i in range(2):
                etl_5_step(i)

            # Workload 1: Sequential 5-step ETL
            seq_lat: list[float] = []
            seq_ok = 0
            seq_fail = 0
            t_start = time.perf_counter()
            for i in range(20):
                t0 = time.perf_counter()
                try:
                    etl_5_step(100 + i)
                    seq_ok += 1
                except Exception as exc:
                    sys.stderr.write(f"prefect seq[{i}] failed: {exc}\n")
                    seq_fail += 1
                seq_lat.append((time.perf_counter() - t0) * 1000.0)
            seq_elapsed = time.perf_counter() - t_start

            # Workload 2: Concurrent 4-worker 4-step ETL
            conc_lat: list[float] = []
            conc_ok = 0
            conc_fail = 0
            t_start = time.perf_counter()
            with ThreadPoolExecutor(max_workers=4) as pool:
                def _run_conc(idx: int) -> tuple[bool, float]:
                    t0 = time.perf_counter()
                    try:
                        etl_3_step(200 + idx)
                        return True, (time.perf_counter() - t0) * 1000.0
                    except Exception as exc:
                        sys.stderr.write(f"prefect conc[{idx}] failed: {exc}\n")
                        return False, (time.perf_counter() - t0) * 1000.0

                for ok, dt in pool.map(_run_conc, range(24)):
                    if ok:
                        conc_ok += 1
                    else:
                        conc_fail += 1
                    conc_lat.append(dt)
            conc_elapsed = time.perf_counter() - t_start

            # Workload 3: Retry (1 failure -> succeed) + Cache hit
            retry_lat: list[float] = []
            retry_ok = 0
            retry_fail = 0
            t_start = time.perf_counter()
            for i in range(10):
                t0 = time.perf_counter()
                attempts: dict[int, int] = {}
                exec_cnt = {"count": 0}

                @task(name="flaky-extract", retries=1, retry_delay_seconds=0)
                def t_flaky(bid: int) -> dict:
                    return step_flaky_extract(bid, attempts)

                @task(name="expensive-transform", cache_policy=INPUTS)
                def t_cached(bid: int) -> str:
                    return step_expensive_transform(bid, exec_cnt)

                @flow(name="retry-cache-write")
                def f_write(bid: int) -> str:
                    t_flaky(bid)
                    return t_cached(bid)

                @flow(name="retry-cache-hit")
                def f_hit(bid: int) -> str:
                    return t_cached(bid)

                try:
                    w = f_write(i)
                    h = f_hit(i)
                    assert w == h
                    assert attempts[i] == 2
                    assert exec_cnt["count"] == 1
                    retry_ok += 1
                except Exception as exc:
                    sys.stderr.write(f"prefect retry[{i}] failed: {exc}\n")
                    retry_fail += 1
                retry_lat.append((time.perf_counter() - t0) * 1000.0)
            retry_elapsed = time.perf_counter() - t_start

            stop_monitor.set()
            mon_thread.join(timeout=2)

            result = {
                "orchestrator": "prefect",
                "version": prefect.__version__,
                "mode": "server_http_sqlite",
                "server_startup_ms": round(startup_ms, 2),
                "server_idle_rss_mb": round(idle_rss, 2),
                "server_peak_rss_mb": round(peak_rss, 2),
                "etl_5_step_sequential": summarize_latencies(seq_lat, seq_elapsed, 5, seq_ok, seq_fail),
                "etl_concurrent_4w": summarize_latencies(conc_lat, conc_elapsed, 4, conc_ok, conc_fail),
                "retry_and_cache": summarize_latencies(retry_lat, retry_elapsed, 3, retry_ok, retry_fail),
            }
            print(json.dumps(result))
        finally:
            stop_monitor.set()
            kill_process_tree(proc.pid)


if __name__ == "__main__":
    main()
