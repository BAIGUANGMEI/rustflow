"""Run with `python examples/orders.py` against a local rustflow server."""

from collections import Counter

from rustflow import create_table_artifact, flow, get_run_logger, get_task_context, task


@task(retries=1)
def load_orders():
    log = get_run_logger()
    if get_task_context().attempt == 1:
        log.warning("Simulated timeout on the first request")
        raise TimeoutError("Order API timeout (simulated)")
    orders = [("Web", 25)] * 72 + [("App", 30)] * 36 + [("Store", 45)] * 12
    log.info(f"Loaded {len(orders)} orders on the second attempt")
    return orders


@task
def order_counts(orders):
    return Counter(channel for channel, _ in orders)


@task
def revenue(orders):
    totals = Counter()
    for channel, amount in orders:
        totals[channel] += amount
    return totals


@task
def publish_report(counts, totals):
    rows = [
        {"Channel": channel, "Orders": count, "Revenue (USD)": totals[channel]}
        for channel, count in counts.most_common()
    ]
    create_table_artifact(rows, key="daily-orders", description="Daily orders by channel")
    get_run_logger().info(f"Published a report for {len(rows)} channels")
    return rows


@flow
def daily_orders():
    orders = load_orders.submit()
    counts = order_counts.submit(orders)
    totals = revenue.submit(orders)
    return publish_report.submit(counts, totals).result()


if __name__ == "__main__":
    print(daily_orders())
