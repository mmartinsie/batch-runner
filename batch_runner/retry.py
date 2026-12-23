"""The rule that decides whether a failed attempt is retried, and when."""

from dataclasses import dataclass
from random import Random

from batch_runner.processing import BadInputError


@dataclass(frozen=True)
class RetryPolicy:
    max_attempts: int = 5
    # The delay doubles after each attempt: 1, 2, 4 and 8 minutes.
    first_delay_seconds: float = 60.0


def next_attempt_at(
    error: Exception, attempt: int, now: float, policy: RetryPolicy, rng: Random
) -> float | None:
    """Return the time of the next attempt, or None if the failure is final.

    Every error except bad input is retried, also the unexpected ones: a bug that
    affects one attempt should not fail the item, and max_attempts limits the cost.
    """
    if isinstance(error, BadInputError) or attempt >= policy.max_attempts:
        return None
    delay = policy.first_delay_seconds * 2 ** (attempt - 1)
    # Items that failed together must not come back together. The jitter removes at most
    # half, so that the API always gets some time to recover.
    return now + delay * rng.uniform(0.5, 1.0)
