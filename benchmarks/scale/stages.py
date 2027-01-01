"""Shared stages. Keep the expected digest with the payload on every backend."""
import sys

import workloads as w


def ingest(batch: int, records: int, expected: str) -> dict:
    return {"data": w.step_ingest(batch, records), "expected": expected}


def validate(item: dict) -> dict:
    return {"data": w.step_validate(item["data"]), "expected": item["expected"]}


def enrich(item: dict) -> dict:
    return {"data": w.step_enrich(item["data"]), "expected": item["expected"]}


def aggregate(item: dict) -> dict:
    return {"data": w.step_aggregate(item["data"]), "expected": item["expected"]}


def publish(item: dict) -> dict:
    if sys.version_info[:2] != (3, 12):
        raise RuntimeError("benchmark requires CPython 3.12")
    result = w.step_publish(item["data"])
    if result["digest"] != item["expected"]:
        raise ValueError("order digest mismatch")
    return result


STEPS = (ingest, validate, enrich, aggregate, publish)


def pipeline(steps, **params):
    first, *rest = steps
    result = first(**params)
    for step in rest:
        result = step(result)
    return result
