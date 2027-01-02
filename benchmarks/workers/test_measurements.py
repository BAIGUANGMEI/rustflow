"""Regression checks for publication. No GPU, SDK or server required."""
from copy import deepcopy
import unittest

import worker_results as results


class WorkerResults(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = results.read(results.DATA)

    def test_percentiles_and_warmups(self):
        self.assertEqual(results.p95(range(1, 31)), 29)
        changed = deepcopy(self.report)
        for row in changed["rows"]:
            if row["trial"] < 0:
                row["e2e_ns"] += 10**12
        self.assertEqual(results.table(changed), results.table(self.report))
        for worker in results.WORKERS:
            for count in results.BATCHES:
                self.assertEqual(len(results.samples(changed, worker, count)), changed["rounds"])

    def test_bad_observations(self):
        for change in ({"worker": "unknown"}, {"trial": 42}, {"count": 99},
                       {"batch_ns": 0}, {"e2e_ns": 1}, {"sha256": "0" * 64}):
            with self.subTest(change=change):
                data = deepcopy(self.report)
                next(r for r in data["rows"] if r["count"] and r["worker"] == "gpu").update(change)
                with self.assertRaises(ValueError):
                    results.validate(data)

    def test_incomplete_runs(self):
        for field in ("completed", "remaining_leases"):
            data = deepcopy(self.report)
            data[field] += 1
            with self.assertRaises(ValueError):
                results.validate(data)


if __name__ == "__main__":
    unittest.main()
