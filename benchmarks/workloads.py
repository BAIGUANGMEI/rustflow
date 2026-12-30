"""Shared real-business e-commerce order ETL workload used identically across all orchestrators."""

from __future__ import annotations

import hashlib
import json
from typing import Any

FX_RATES: dict[str, float] = {
    "USD": 1.0,
    "EUR": 1.08,
    "GBP": 1.27,
    "JPY": 0.0067,
    "CNY": 0.138,
}
CURRENCIES = ("USD", "EUR", "GBP", "JPY", "CNY")
REGIONS = ("na-east", "eu-west", "ap-northeast", "ap-southeast")
STATUSES = ("paid", "paid", "paid", "paid", "refunded", "pending")


def step_ingest(batch_id: int, record_count: int = 500) -> str:
    """Generates `record_count` realistic order JSON records for a batch."""
    records: list[dict[str, Any]] = []
    for i in range(record_count):
        seed = batch_id * 10_000 + i
        currency = CURRENCIES[seed % len(CURRENCIES)]
        raw_amount = 15.0 + float((seed * 37) % 1985) + float(seed % 99) / 100.0
        records.append(
            {
                "order_id": f"ORD-{batch_id:04d}-{i:05d}",
                "customer_id": f"CUST-{(seed * 13) % 5000:05d}",
                "region": REGIONS[seed % len(REGIONS)],
                "currency": currency,
                "amount": round(raw_amount if currency != "JPY" else raw_amount * 150.0, 2),
                "status": STATUSES[seed % len(STATUSES)],
                "items": (seed % 5) + 1,
            }
        )
    return json.dumps(records)


def step_validate(raw_json: str) -> list[dict[str, Any]]:
    """Parses JSON payload and keeps valid non-negative paid orders."""
    orders = json.loads(raw_json)
    valid: list[dict[str, Any]] = []
    for order in orders:
        if (
            order.get("order_id")
            and order.get("status") == "paid"
            and isinstance(order.get("amount"), (int, float))
            and order["amount"] >= 0
            and order.get("currency") in FX_RATES
        ):
            valid.append(order)
    return valid


def step_enrich(valid_orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Normalizes amounts to USD using deterministic FX rates and assigns customer tier."""
    enriched: list[dict[str, Any]] = []
    for order in valid_orders:
        amount_usd = round(float(order["amount"]) * FX_RATES[order["currency"]], 2)
        tier = "enterprise" if amount_usd >= 1200.0 else ("growth" if amount_usd >= 400.0 else "standard")
        enriched.append(
            {
                **order,
                "amount_usd": amount_usd,
                "tier": tier,
            }
        )
    return enriched


def step_aggregate(enriched_orders: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregates revenue and order counts by region and tier."""
    total_usd = 0.0
    total_items = 0
    by_region: dict[str, float] = {}
    by_tier: dict[str, int] = {}

    for order in enriched_orders:
        amt = float(order["amount_usd"])
        region = str(order["region"])
        tier = str(order["tier"])
        total_usd += amt
        total_items += int(order["items"])
        by_region[region] = round(by_region.get(region, 0.0) + amt, 2)
        by_tier[tier] = by_tier.get(tier, 0) + 1

    top_region = max(by_region.items(), key=lambda kv: kv[1])[0] if by_region else "none"
    return {
        "order_count": len(enriched_orders),
        "total_items": total_items,
        "total_usd": round(total_usd, 2),
        "top_region": top_region,
        "by_region": by_region,
        "by_tier": by_tier,
    }


def step_publish(summary: dict[str, Any]) -> dict[str, Any]:
    """Serializes final report JSON and returns a deterministic SHA-256 digest."""
    canonical = json.dumps(summary, sort_keys=True, separators=(",", ":")).encode("utf-8")
    digest = hashlib.sha256(canonical).hexdigest()
    return {"digest": digest, "order_count": summary["order_count"], "total_usd": summary["total_usd"]}


def step_flaky_extract(batch_id: int, attempts: dict[int, int]) -> dict[str, Any]:
    """Fails once on attempt 1 for a given batch_id, then succeeds on attempt 2."""
    count = attempts.get(batch_id, 0) + 1
    attempts[batch_id] = count
    if count == 1:
        raise RuntimeError(f"transient upstream timeout on batch {batch_id}")
    return {"batch_id": batch_id, "attempt": count, "rows": 500}


def step_expensive_transform(batch_id: int, exec_counter: dict[str, int]) -> str:
    """Deterministic artifact calculation tracked by execution counter to prove cache hits."""
    exec_counter["count"] = exec_counter.get("count", 0) + 1
    payload = f"artifact-batch-{batch_id}-v1".encode("utf-8")
    return hashlib.sha256(payload).hexdigest()[:16]


def percentile(values: list[float], p: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(round((len(ordered) - 1) * p))
    return ordered[min(max(idx, 0), len(ordered) - 1)]


def summarize_latencies(
    latencies_ms: list[float],
    elapsed_s: float,
    tasks_per_flow: int,
    succeeded: int,
    failed: int = 0,
) -> dict[str, Any]:
    return {
        "flows": succeeded + failed,
        "succeeded": succeeded,
        "failed": failed,
        "tasks_per_flow": tasks_per_flow,
        "elapsed_ms": round(elapsed_s * 1000.0, 2),
        "flows_per_sec": round(succeeded / elapsed_s, 2) if elapsed_s > 0 else 0.0,
        "tasks_per_sec": round((succeeded * tasks_per_flow) / elapsed_s, 2) if elapsed_s > 0 else 0.0,
        "p50_ms": round(percentile(latencies_ms, 0.50), 2),
        "p95_ms": round(percentile(latencies_ms, 0.95), 2),
        "p99_ms": round(percentile(latencies_ms, 0.99), 2),
    }
