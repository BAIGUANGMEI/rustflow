"""Benchmark runner for Dagster (real file-backed SQLite DagsterInstance, execute_in_process)."""

import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor

import dagster
from dagster import DagsterInstance, OpExecutionContext, RetryPolicy, job, op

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


def main() -> None:
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp:
        instance = DagsterInstance.local_temp(tmp)

        @op
        def ingest_op(context: OpExecutionContext) -> str:
            batch_id = int(context.op_config["batch_id"])
            context.log.info(f"ingest batch {batch_id}")
            return step_ingest(batch_id)

        @op
        def validate_op(context: OpExecutionContext, raw: str) -> list[dict]:
            context.log.info("validate orders")
            return step_validate(raw)

        @op
        def enrich_op(context: OpExecutionContext, orders: list[dict]) -> list[dict]:
            context.log.info(f"enrich {len(orders)} orders")
            return step_enrich(orders)

        @op
        def aggregate_op(context: OpExecutionContext, orders: list[dict]) -> dict:
            context.log.info("aggregate summary")
            return step_aggregate(orders)

        @op
        def publish_op(context: OpExecutionContext, summary: dict) -> dict:
            context.log.info(f"publish {summary['order_count']} orders")
            return step_publish(summary)

        @job
        def etl_5_step_job():
            publish_op(aggregate_op(enrich_op(validate_op(ingest_op()))))

        @job
        def etl_3_step_job():
            aggregate_op(enrich_op(validate_op(ingest_op())))

        # Warmup
        for i in range(2):
            res = etl_5_step_job.execute_in_process(
                instance=instance,
                run_config={"ops": {"ingest_op": {"config": {"batch_id": i}}}},
            )
            assert res.success

        # Workload 1: Sequential 5-step ETL
        seq_lat: list[float] = []
        seq_ok = 0
        seq_fail = 0
        t_start = time.perf_counter()
        for i in range(20):
            t0 = time.perf_counter()
            res = etl_5_step_job.execute_in_process(
                instance=instance,
                run_config={"ops": {"ingest_op": {"config": {"batch_id": 100 + i}}}},
            )
            if res.success:
                seq_ok += 1
            else:
                seq_fail += 1
            seq_lat.append((time.perf_counter() - t0) * 1000.0)
        seq_elapsed = time.perf_counter() - t_start

        # Workload 2: Concurrent 4-worker 3-step ETL (shared SQLite DagsterInstance)
        conc_lat: list[float] = []
        conc_ok = 0
        conc_fail = 0
        t_start = time.perf_counter()
        with ThreadPoolExecutor(max_workers=4) as pool:
            def _run_conc(idx: int) -> tuple[bool, float]:
                t0 = time.perf_counter()
                try:
                    res = etl_3_step_job.execute_in_process(
                        instance=instance,
                        run_config={"ops": {"ingest_op": {"config": {"batch_id": 200 + idx}}}},
                    )
                    return bool(res.success), (time.perf_counter() - t0) * 1000.0
                except Exception:
                    return False, (time.perf_counter() - t0) * 1000.0

            for ok, dt in pool.map(_run_conc, range(24)):
                if ok:
                    conc_ok += 1
                else:
                    conc_fail += 1
                conc_lat.append(dt)
        conc_elapsed = time.perf_counter() - t_start

        # Workload 3: Retry (1 failure -> succeed). Dagster caches via IO managers / memoization;
        # here we benchmark its native RetryPolicy + op execution.
        retry_lat: list[float] = []
        retry_ok = 0
        retry_fail = 0
        t_start = time.perf_counter()
        for i in range(10):
            attempts: dict[int, int] = {}
            exec_cnt = {"count": 0}

            @op(retry_policy=RetryPolicy(max_retries=1, delay=0))
            def flaky_op(context: OpExecutionContext) -> dict:
                bid = int(context.op_config["batch_id"])
                return step_flaky_extract(bid, attempts)

            @op
            def transform_op(context: OpExecutionContext, _meta: dict) -> str:
                bid = int(context.op_config["batch_id"])
                return step_expensive_transform(bid, exec_cnt)

            @job
            def retry_job():
                transform_op(flaky_op())

            t0 = time.perf_counter()
            try:
                res = retry_job.execute_in_process(
                    instance=instance,
                    run_config={
                        "ops": {
                            "flaky_op": {"config": {"batch_id": i}},
                            "transform_op": {"config": {"batch_id": i}},
                        }
                    },
                )
                assert res.success
                assert attempts[i] == 2
                assert exec_cnt["count"] == 1
                retry_ok += 1
            except Exception:
                retry_fail += 1
            retry_lat.append((time.perf_counter() - t0) * 1000.0)
        retry_elapsed = time.perf_counter() - t_start

        result = {
            "orchestrator": "dagster",
            "version": dagster.__version__,
            "mode": "in_process_sqlite_direct",
            "server_startup_ms": None,
            "server_idle_rss_mb": None,
            "server_peak_rss_mb": None,
            "etl_5_step_sequential": summarize_latencies(seq_lat, seq_elapsed, 5, seq_ok, seq_fail),
            "etl_concurrent_4w": summarize_latencies(conc_lat, conc_elapsed, 4, conc_ok, conc_fail),
            "retry_and_cache": summarize_latencies(retry_lat, retry_elapsed, 2, retry_ok, retry_fail),
        }
        print(json.dumps(result))


if __name__ == "__main__":
    main()
