"""Run in the isolated interpreter created by smoke_release.py."""

from pathlib import Path
import sys


def main() -> None:
    sys.path.insert(0, str(Path.cwd() / "sdk"))
    from rustflow import flow, get_task_context, task

    attempts = []

    @task(name="retry-once", retries=1, retry_delay_seconds=0.01)
    def double(value: int) -> int:
        attempts.append(get_task_context().attempt)
        if len(attempts) == 1:
            raise RuntimeError("expected failure on first attempt")
        return value * 2

    @flow(name="release-smoke", namespace="ci", api_url=sys.argv[1])
    def sample() -> int:
        return double(21)

    result = sample()
    if result != 42 or attempts != [1, 2]:
        raise SystemExit(f"incorrect SDK result {result}, attempts {attempts}")


if __name__ == "__main__":
    main()
