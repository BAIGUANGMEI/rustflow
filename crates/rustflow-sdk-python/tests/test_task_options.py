"""Invalid task options must fail before creating a server-side task run."""

import pytest

from rustflow import task


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("retries", 2_147_483_647),
        ("retries", 0.5),
        ("retries", True),
        ("retry_delay_seconds", float("nan")),
        ("retry_delay_seconds", float("inf")),
        ("retry_delay_seconds", 10**100),
        ("concurrency_slots", 2**63),
        ("concurrency_slots", 1.5),
        ("concurrency_ttl_seconds", float("-inf")),
        ("concurrency_retry_after_seconds", 1e300),
        ("concurrency_retry_after_seconds", "1"),
    ],
)
def test_bad_task_options_are_rejected_at_definition_time(key, value) -> None:
    with pytest.raises(ValueError, match=key):
        task(concurrency_tag="pool", **{key: value})


def test_valid_limits_and_existing_lower_bounds_are_accepted() -> None:
    task(retries=2_147_483_646, retry_delay_seconds=0)
    task(retries=-1, retry_delay_seconds=-0.5)
    task(concurrency_tag="pool", concurrency_slots=1, concurrency_ttl_seconds=0.5)
