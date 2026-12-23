import pytest

from batch_runner.fake_api import FakeApi, FakeApiSettings
from batch_runner.processing import BadInputError, TemporaryError

KEYS = [f"r1/{n}" for n in range(100)]


def call(api: FakeApi, key: str) -> str:
    try:
        return api.process("x", key)
    except (TemporaryError, BadInputError) as error:
        return str(error)


def test_same_seed_gives_the_same_results_in_any_order() -> None:
    settings = FakeApiSettings(
        rate_limit_rate=0.2, empty_output_rate=0.2, bad_input_rate=0.2
    )
    first, second = FakeApi(settings), FakeApi(settings)

    results = {key: call(first, key) for key in KEYS}
    assert {key: call(second, key) for key in reversed(KEYS)} == results
    assert set(results.values()) == {"processed x", "rate_limit", "", "bad_input"}


def test_bad_input_fails_on_every_call() -> None:
    api = FakeApi(FakeApiSettings(bad_input_rate=0.5))
    first = [call(api, key) for key in KEYS]
    assert [call(api, key) for key in KEYS] == first
    assert set(first) == {"processed x", "bad_input"}


def test_slow_call_stops_at_the_timeout() -> None:
    waits: list[float] = []
    settings = FakeApiSettings(min_seconds=20, max_seconds=300, timeout_seconds=10)
    with pytest.raises(TemporaryError, match="timeout"):
        FakeApi(settings, sleep=waits.append).process("x", "r1/a")
    assert waits == [10]
