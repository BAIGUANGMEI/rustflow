"""Regression tests for the performance report checks."""
import unittest
from copy import deepcopy

from check_performance import compare, SUITES, validate, workloads


def report():
    return dict(backend="sqlite", workloads=workloads(False), repeats=3,
                samples=[dict(suite=s, elapsed_ms=t, drained_ms=t + 5)
                         for names in SUITES.values() for s in names for t in (9, 10, 11)])


class PerformanceChecks(unittest.TestCase):
    def test_medians_and_background_regression(self):
        base = report()
        new = deepcopy(base)
        new["samples"][0]["elapsed_ms"] = 500
        self.assertEqual(compare(new, base, 0.20), [])
        for row in new["samples"]:
            if row["suite"] == "grpc_end_to_end":
                row["drained_ms"] *= 2
        errors = compare(new, base, 0.20)
        self.assertEqual(len(errors), 1)
        self.assertIn("drained_ms", errors[0])

    def test_reject_incompatible_or_partial_reports(self):
        for bad in [dict(backend="postgres"), dict(workloads=workloads(True)), dict(samples=[])]:
            with self.assertRaises(ValueError):
                compare(report(), {**report(), **bad}, 0.20)

    def test_event_counts_and_percentiles(self):
        row = dict(backend="sqlite", suite="event_ingest_and_fanout", ops=101, latency_samples=11,
                   elapsed_ms=10, ops_per_sec=10100, p50_ms=0.5, p95_ms=0.9, p99_ms=1)
        spec = dict(iterations=101)
        validate([row], "sqlite", "events", spec)
        for invalid in [dict(ops=99), dict(latency_samples=10), dict(p95_ms=1.5),
                        dict(p99_ms=float("nan")), dict(ops_per_sec=0)]:
            with self.assertRaises(ValueError):
                validate([{**row, **invalid}], "sqlite", "events", spec)


if __name__ == "__main__":
    unittest.main()
