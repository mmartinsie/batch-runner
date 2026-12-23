from pathlib import Path

import pytest

from batch_runner.finish import finalize_runs
from batch_runner.report import ProgressLog
from batch_runner.store import ClaimedItem, Store

NOW = 1_000.0


@pytest.fixture(autouse=True)
def info_logs(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level("INFO")


def claim(store: Store) -> ClaimedItem:
    item = store.claim_item("w1", NOW, lease_seconds=120, max_running=200)
    assert item is not None
    return item


def test_progress_shows_items_by_state_and_the_time_left(
    store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {str(n): "" for n in range(10)}, NOW)
    # Before this process starts to watch, so it must not count for the speed.
    store.save_success(claim(store), "output")
    progress = ProgressLog(interval_seconds=5)
    progress.log(store, NOW)
    assert "succeeded=1 failed=0 seconds_left=unknown" in caplog.text

    store.save_success(claim(store), "output")
    store.mark_failed(claim(store), "bad_input")
    claim(store)
    progress.log(store, NOW + 10)
    # 2 items in 10 seconds, and 7 are left.
    assert (
        "run_progress run=r1 pending=6 running=1 succeeded=2 failed=1 seconds_left=35"
        in caplog.text
    )


def test_progress_waits_for_its_interval(
    store: Store, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    claim(store)
    progress = ProgressLog(interval_seconds=5)
    for now in (NOW, NOW + 4, NOW + 5):
        progress.log(store, now)
    assert caplog.text.count("run_progress") == 2


def test_summary_has_totals_retries_and_failures_by_reason(
    store: Store, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {str(n): "" for n in range(4)}, NOW)
    for _ in range(2):  # two retries
        store.schedule_retry(claim(store), "timeout", next_attempt_at=NOW)
    for reason in ("bad_input", "timeout", "bad_input"):
        store.mark_failed(claim(store), reason)
    store.save_success(claim(store), "output")

    finalize_runs(store, tmp_path, NOW + 60)
    assert (
        "run_ended run=r1 status=failed total=4 succeeded=1 failed=3 retries=2"
        " failures=bad_input:2,timeout:1 duration_seconds=60" in caplog.text
    )


def test_summary_without_failures(
    store: Store, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    store.save_success(claim(store), "output")
    finalize_runs(store, tmp_path, NOW)
    assert "retries=0 failures=none" in caplog.text
