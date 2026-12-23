import logging
from random import Random

import pytest

from batch_runner.model import ItemState
from batch_runner.processing import BadInputError, Processor, TemporaryError
from batch_runner.retry import RetryPolicy
from batch_runner.store import ClaimedItem, ItemStatus, Store
from batch_runner.worker import WorkerSettings, process_next

NOW = 1_000.0
SETTINGS = WorkerSettings(retry=RetryPolicy(max_attempts=3, first_delay_seconds=10))


def process(store: Store, processor: Processor, now: float = NOW) -> bool:
    return process_next(store, processor, "w1", SETTINGS, lambda: now, Random(1))


def always_raise(error: Exception) -> Processor:
    def processor(item_input: str, key: str) -> str:
        raise error

    return processor


def test_success_is_saved_and_the_api_gets_the_idempotency_key(store: Store) -> None:
    store.create_run("r1", {"a": "input a"}, NOW)
    calls = []

    def processor(item_input: str, key: str) -> str:
        calls.append((item_input, key))
        return "result"

    assert process(store, processor) is True
    assert calls == [("input a", "r1/a")]
    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.SUCCEEDED, attempts=1, output="result", failure_reason=None
    )
    assert process(store, processor) is False


def test_temporary_failure_is_retried_later_and_can_succeed(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    process(store, always_raise(TemporaryError("timeout")))

    status = store.item_status("r1", "a")
    assert (status.state, status.failure_reason) == (ItemState.PENDING, "timeout")
    assert process(store, lambda *_: "result", now=NOW + 1) is False  # too early

    assert process(store, lambda *_: "result", now=NOW + 10) is True
    status = store.item_status("r1", "a")
    assert (status.state, status.attempts) == (ItemState.SUCCEEDED, 2)


def test_bad_input_fails_without_a_retry(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    process(store, always_raise(BadInputError("missing_field")))

    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.FAILED, attempts=1, output=None, failure_reason="missing_field"
    )


@pytest.mark.parametrize("empty", ["", " \n"])
def test_output_that_stays_empty_ends_as_failed(store: Store, empty: str) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    for attempt in range(3):
        assert process(store, lambda *_: empty, now=NOW + attempt * 100) is True

    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.FAILED, attempts=3, output=None, failure_reason="empty_output"
    )


def test_unexpected_error_is_logged_with_traceback_and_retried(
    store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    assert process(store, always_raise(KeyError("bug"))) is True

    status = store.item_status("r1", "a")
    assert status.state is ItemState.PENDING
    assert status.failure_reason == "unexpected_KeyError"
    [record] = caplog.records
    assert record.levelno == logging.ERROR
    assert "Traceback" in caplog.text


@pytest.mark.parametrize("late_result", ["late", ""], ids=["success", "failure"])
def test_late_result_is_dropped_when_another_worker_has_the_item(
    store: Store, caplog: pytest.LogCaptureFixture, late_result: str
) -> None:
    store.create_run("r1", {"a": ""}, NOW)

    def lose_the_item(item_input: str, key: str) -> str:
        # While w1 waits for the API, its item goes back to pending and w2 takes it.
        first_claim = ClaimedItem("r1", "a", "", worker_id="w1", attempt=1)
        store.schedule_retry(first_claim, "lease_expired", NOW)
        store.claim_item("w2", NOW, lease_seconds=120, max_running=200)
        return late_result

    assert process(store, lose_the_item) is True
    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.RUNNING, attempts=2, output=None, failure_reason="lease_expired"
    )
    assert "result_dropped" in caplog.text
