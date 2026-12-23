from random import Random

import pytest

from batch_runner.processing import BadInputError, TemporaryError
from batch_runner.retry import RetryPolicy, next_attempt_at

NOW = 1_000.0
POLICY = RetryPolicy(max_attempts=5, first_delay_seconds=60)


@pytest.mark.parametrize(
    ("attempt", "longest_delay"), [(1, 60), (2, 120), (3, 240), (4, 480)]
)
def test_delay_doubles_and_jitter_removes_at_most_half(
    attempt: int, longest_delay: float
) -> None:
    rng = Random(1)
    delays = []
    for _ in range(200):
        retry_at = next_attempt_at(TemporaryError("timeout"), attempt, NOW, POLICY, rng)
        assert retry_at is not None
        delays.append(retry_at - NOW)

    assert longest_delay / 2 <= min(delays)
    assert max(delays) <= longest_delay
    # The delays are spread over the range, not all the same.
    assert max(delays) - min(delays) > longest_delay / 4


def test_last_attempt_is_final() -> None:
    error = TemporaryError("timeout")
    assert next_attempt_at(error, 5, NOW, POLICY, Random(1)) is None


def test_bad_input_is_final_on_the_first_attempt() -> None:
    error = BadInputError("missing field")
    assert next_attempt_at(error, 1, NOW, POLICY, Random(1)) is None


def test_unexpected_error_is_retried() -> None:
    assert next_attempt_at(KeyError("bug"), 1, NOW, POLICY, Random(1)) is not None


def test_times_are_configurable() -> None:
    policy = RetryPolicy(max_attempts=2, first_delay_seconds=0)
    error = TemporaryError("timeout")
    assert next_attempt_at(error, 1, NOW, policy, Random(1)) == NOW
    assert next_attempt_at(error, 2, NOW, policy, Random(1)) is None
