"""Five TaskFlow tasks with native XCom transport."""
from datetime import datetime, timezone

from airflow.sdk import dag, get_current_context, task
from stages import STEPS, ingest


@task(multiple_outputs=False)
def start_batch():
    return ingest(**get_current_context()["dag_run"].conf)


@dag(dag_id="orders", schedule=None, start_date=datetime(2024, 1, 1, tzinfo=timezone.utc),
     catchup=False, max_active_runs=16, max_active_tasks=16)
def orders():
    result = start_batch()
    for stage in STEPS[1:]:
        result = task(multiple_outputs=False)(stage)(result)


dag_object = orders()
