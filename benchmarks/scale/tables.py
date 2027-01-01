"""Check or refresh the measured rows in the READMEs, report and website."""
import argparse
import json
import statistics as stats

import criterion_data
import results


def service_rows(data, details=False):
    lines = []
    for engine in results.services_by_rate(data):
        name = ("Apache " if engine == "airflow" else "") + results.NAMES[engine]
        name += " " + results.VERSIONS[engine]
        medians = []
        for clients in results.SIZES:
            rates, times = results.group(data[engine], clients)
            median = stats.median(rates)
            medians.append(f"{median:.2f}")
            tail = [f"{results.quantile(times, p):,.1f}" for p in (50, 95, 99)]
            if details:
                cells = [name, str(clients), str(len(times)), f"{median:.2f}",
                         f"{min(rates):.2f}–{max(rates):.2f}", *tail]
                lines.append("| " + " | ".join(cells) + " |")
        if not details:
            lines.append("| " + " | ".join([name, *medians, *tail[:2]]) + " |")
    return "\n".join(lines)


def native_rows(native, zh=False):
    metrics = [
        ("scheduler_cold", "Cold scan of 10,000 schedules", "冷启动扫描 10,000 个调度", "elapsed_ms", "ms"),
        ("scheduler_idle", "Idle scan, p95 of 100 ticks", "空闲扫描 100 次的 P95", "p95_ms", "ms"),
        ("scheduler_burst", "1,000 simultaneous due slots", "1,000 个同时到期的调度", "elapsed_ms", "ms"),
        ("work_claiming_contention", "10,000 claims, 128 clients", "128 并发认领 10,000 条运行", "ops_per_sec", "runs/s"),
        ("event_ingest_and_fanout", "10,000 events", "写入 10,000 个事件", "ops_per_sec", "events/s"),
        ("grpc_end_to_end", "1,000 two-task workflows", "1,000 条双任务工作流", "ops_per_sec", "flows/s"),
        ("grpc_end_to_end", "gRPC latency, p99", "gRPC 延迟 P99", "p99_ms", "ms"),
        ("grpc_end_to_end", "gRPC through delivery drain", "gRPC 从启动到投递清空", "drained_ms", "ms"),
        ("backlog_drain", "10,000 events through both queues", "10,000 个事件经两条队列排空", "elapsed_ms", "ms"),
    ]
    lines = []
    for suite, en_label, zh_label, key, unit in metrics:
        name = zh_label if zh else en_label
        values = [stats.median(r[key] for r in native[db, suite]) for db in ("sqlite", "postgres")]
        lines.append(f"| {name} | {unit} | {values[0]:,.2f} | {values[1]:,.2f} |")
    return "\n".join(lines)


def hot_rows(data):
    criterion_data.validate(data)
    rows = []
    for key in criterion_data.LABELS:
        item = data[key]
        lower, upper = item["mean_ci95_ns"]
        rows.append(f"| `{key}` | {item['mean_ns']:,.2f} | {lower:,.2f}–{upper:,.2f} |")
    return "\n".join(rows)


def replace_rows(text, key, rows):
    """Locate the table by the comment above its header, keeping the table valid Markdown."""
    marker = f"<!-- scale:{key} -->\n\n"
    if text.count(marker) != 1:
        raise ValueError(f"expected one marker for {key}")
    head, table = text.split(marker)
    headings, alignment, rest = table.split("\n", 2)
    _, tail = rest.split("\n\n", 1)
    return head + marker + "\n".join([headings, alignment, rows, "", tail])


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--write", action="store_true")
    args = p.parse_args()
    data = results.read_all(results.DATA)
    native = results.native(results.DATA)
    hot = json.loads((results.DATA / "criterion.json").read_text())
    for name in ("README.md", "README.zh-CN.md", "docs/benchmarks.md",
                 "website/guide/benchmarks.md", "website/zh/guide/benchmarks.md"):
        path = results.ROOT / name
        old = path.read_text(encoding="utf8")
        updated = old
        # The website's interactive service chart reads summary.csv directly.
        if not name.startswith("website/"):
            updated = replace_rows(old, "services", service_rows(data, name.startswith("docs/")))
        if name.endswith("/benchmarks.md"):
            updated = replace_rows(updated, "native", native_rows(native, zh="/zh/" in name))
            updated = replace_rows(updated, "criterion", hot_rows(hot))
        if old != updated:
            if not args.write:
                raise SystemExit(f"stale table in {name}")
            path.write_text(updated, encoding="utf8", newline="\n")
        print("Checked", name)


if __name__ == "__main__":
    main()
