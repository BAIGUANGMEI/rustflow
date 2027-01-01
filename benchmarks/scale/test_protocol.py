"""Fast protocol regressions, no server or network required."""
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import client
import stages
import windmill_job


class ProtocolTests(unittest.TestCase):
    def test_parameters_and_digest(self):
        params = client.parameters(10100)
        reference = stages.pipeline(stages.STEPS, **params)
        self.assertEqual(reference["digest"], params["expected"])
        self.assertGreater(reference["order_count"], 0)
        params["batch"] += 1
        with self.assertRaisesRegex(ValueError, "digest"):
            stages.pipeline(stages.STEPS, **params)

    def test_inline_modules(self):
        params = client.parameters(11600)
        item = None
        modules = windmill_job.definition()["value"]["modules"]
        self.assertEqual([m["id"] for m in modules], [s.__name__ for s in stages.STEPS])
        for module in modules:
            scope = {}
            exec(module["value"]["content"], scope)
            item = scope["main"](**params) if item is None else scope["main"](item)
        self.assertEqual(item["digest"], params["expected"])

    def test_closed_loop_failure(self):
        class Broken:
            def submit(self, params):
                return "123"

            def status(self, run):
                return "crashed"

        with patch.object(client, "POLL", 0), self.assertRaisesRegex(RuntimeError, "crashed"):
            client.execute(Broken(), {"batch": 1})

    def test_duplicate_warmup_rejected(self):
        with patch.object(client, "execute", return_value=("duplicate", None)):
            with self.assertRaisesRegex(RuntimeError, "duplicate"):
                client.main("python", True)


if __name__ == "__main__":
    unittest.main()
