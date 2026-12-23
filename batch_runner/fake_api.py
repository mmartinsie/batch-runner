"""A stand-in for the external API: it waits, and sometimes fails."""

import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from random import Random
from threading import Lock

from batch_runner.processing import BadInputError, TemporaryError


@dataclass(frozen=True)
class FakeApiSettings:
    seed: int = 1
    min_seconds: float = 0.0
    max_seconds: float = 0.0
    # Longer than the slowest item (300) and shorter than the grace period (330), so that
    # a worker that drains always sees the end of its calls.
    timeout_seconds: float = 310.0
    rate_limit_rate: float = 0.0
    empty_output_rate: float = 0.0
    bad_input_rate: float = 0.0


class FakeApi:
    """Its method `process` is a Processor."""

    def __init__(
        self, settings: FakeApiSettings, sleep: Callable[[float], None] = time.sleep
    ) -> None:
        self._settings = settings
        self._sleep = sleep
        self._calls: Counter[str] = Counter()
        self._lock = Lock()

    def process(self, item_input: str, idempotency_key: str) -> str:
        s = self._settings
        with self._lock:
            self._calls[idempotency_key] += 1
            call_number = self._calls[idempotency_key]
        # The random numbers depend on the item and the call, not on a shared generator.
        # Otherwise the order of the threads would change the results.
        item_rng = Random(f"{s.seed}/{idempotency_key}")
        call_rng = Random(f"{s.seed}/{idempotency_key}/{call_number}")

        duration = call_rng.uniform(s.min_seconds, s.max_seconds)
        self._sleep(min(duration, s.timeout_seconds))
        if duration > s.timeout_seconds:
            raise TemporaryError("timeout")
        # Bad input depends only on the item, so it fails on every call.
        if item_rng.random() < s.bad_input_rate:
            raise BadInputError("bad_input")
        if call_rng.random() < s.rate_limit_rate:
            raise TemporaryError("rate_limit")
        if call_rng.random() < s.empty_output_rate:
            return ""
        return f"processed {item_input}"
