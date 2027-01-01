"""Two deployments using their native flow and task decorators."""
import json
import os

from stages import STEPS, pipeline

if os.environ["ENGINE"] == "rustflow":
    from rustflow import flow, task
else:
    from prefect import flow, task

steps = [task(f) for f in STEPS]


@flow(name="orders")
def orders(batch: int, records: int, expected: str) -> dict:
    return pipeline(steps, batch=batch, records=records, expected=expected)


if __name__ == "__main__":
    if os.environ["ENGINE"] == "rustflow":
        orders(**json.loads(os.environ["RUSTFLOW_FLOW_RUN_PARAMETERS"]))
    else:
        orders.serve(name="scale", limit=16)
