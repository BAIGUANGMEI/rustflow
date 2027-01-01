"""Exercise sample validation, pairing and interval summaries without external services."""
import copy
from datetime import datetime, timedelta, timezone
import unittest

import results


def log(engine):
    t = datetime(2027, 1, 1, tzinfo=timezone.utc)
    rows = []
    for i, order in enumerate(results.ORDER, 1):
        for c in order:
            n = results.SIZES[c]
            samples = [[i * 10000 + c * 100 + j, 12.0, 150.0 + j] for j in range(n)]
            rows.append(dict(engine=engine, trial=i, clients=c, started=t.isoformat(),
                             records=1000, samples=samples, elapsed_s=i * n, poll_s=.1))
            t += timedelta(seconds=i * n + 1)
    return rows


class ResultsTests(unittest.TestCase):
    def test_validated_stats(self):
        rows = log("rustflow")
        results.validate_waves("rustflow", rows)
        stats = list(results.summaries({"rustflow": rows}))
        self.assertEqual([r["workflows"] for r in stats], [60, 228, 720])
        self.assertEqual(stats[2]["median_flows_s"], .5)
        self.assertEqual(stats[2]["p95_ms"], 377)
        self.assertEqual(results.quantile([25, 5, 10, 12], 50), 10)

    def test_bad_inputs(self):
        rows = log("windmill")
        for mutate in (
            lambda a: a.pop(),
            lambda a: a[1].update(started=a[0]["started"]),
            lambda a: a[2]["samples"][1].__setitem__(0, a[2]["samples"][0][0]),
            lambda a: a[0]["samples"][0].__setitem__(2, float("inf")),
            lambda a: a[0].update(elapsed_s=.5),
            lambda a: a[3].update(poll_s=1),
        ):
            changed = copy.deepcopy(rows)
            mutate(changed)
            with self.assertRaises(ValueError):
                results.validate_waves("windmill", changed)


if __name__ == "__main__":
    unittest.main()
