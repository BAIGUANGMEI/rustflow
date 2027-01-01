"""One run process per job. Keep its five dependent ops in the same executor."""
from dagster import in_process_executor, job, op
from stages import STEPS, ingest


@op(config_schema={"batch": int, "records": int, "expected": str})
def start_batch(context):
    return ingest(**context.op_config)


steps = [op(f) for f in STEPS[1:]]


@job(executor_def=in_process_executor)
def orders():
    result = start_batch()
    for stage in steps:
        result = stage(result)
