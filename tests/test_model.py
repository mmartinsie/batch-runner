import pytest

from batch_runner.model import RunState, final_run_state


@pytest.mark.parametrize(
    ("total", "failed", "expected"),
    [
        (60_000, 0, RunState.COMPLETED),
        (60_000, 300, RunState.COMPLETED),  # exactly 0.5%
        (60_000, 301, RunState.FAILED),
        (60_000, 3_000, RunState.FAILED),  # the empty outputs example in the brief
        (100, 0, RunState.COMPLETED),
        (100, 1, RunState.FAILED),  # in a small run, one failure is already over 0.5%
    ],
)
def test_run_ends_by_failure_limit(total: int, failed: int, expected: RunState) -> None:
    assert final_run_state(total, failed) is expected


@pytest.mark.parametrize(("total", "failed"), [(0, 0), (10, -1), (10, 11)])
def test_impossible_totals_are_rejected(total: int, failed: int) -> None:
    with pytest.raises(ValueError):
        final_run_state(total, failed)
