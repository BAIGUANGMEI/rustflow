"""Produce a deployable five-module OpenFlow using the shared Python source."""
from pathlib import Path

from stages import STEPS
import workloads


def definition():
    root = Path(__file__).resolve().parent
    # Inline the standard-library workload so Windmill needs no package downloads.
    src = Path(workloads.__file__).read_text().split("def step_flaky_extract")[0]
    src += (root / "stages.py").read_text().split("STEPS =")[0].replace("import workloads as w", "").replace("w.step_", "step_")
    modules = []
    for i, stage in enumerate(STEPS):
        if i:
            args = {"item": "results." + STEPS[i - 1].__name__}
            signature = "item: dict"
        else:
            args = {name: "flow_input." + name for name in ("batch", "records", "expected")}
            signature = "batch: int, records: int, expected: str"
        name = stage.__name__
        main = f"\ndef main({signature}):\n    return {name}({', '.join(args)})\n"
        modules.append({"id": name, "value": {
            "type": "rawscript", "language": "python3",
            "content": "# py312\n" + src + main,
            "input_transforms": {k: {"type": "javascript", "expr": v} for k, v in args.items()},
        }})
    return {"path": "u/admin/orders", "summary": "Orders",
            "value": {"modules": modules}, "schema": {"type": "object", "properties": {
                "batch": {"type": "integer"}, "records": {"type": "integer"}, "expected": {"type": "string"}}}}
