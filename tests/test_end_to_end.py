"""The whole flow: a requested run is processed and downstream learns the result."""

import json
from pathlib import Path
from random import Random
from threading import Event, Timer

import pytest

from batch_runner.downstream import FakeDownstream, Notification
from batch_runner.fake_api import FakeApi, FakeApiSettings
from batch_runner.finish import finish_runs
from batch_runner.model import RunState
from batch_runner.retry import RetryPolicy
from batch_runner.store import Store
from batch_runner.worker import WorkerSettings, run_worker

NOW = 1_000.0
SETTINGS = WorkerSettings(
    slots=8,
    max_running=5,
    poll_seconds=0.001,
    finish_seconds=0.001,
    retry=RetryPolicy(max_attempts=5, first_delay_seconds=0),
)


@pytest.mark.parametrize(
    ("bad_input_rate", "status", "started"),
    [(0.0, RunState.COMPLETED, ["r1"]), (0.2, RunState.FAILED, [])],
    ids=["completed", "failed"],
)
def test_requested_run_reaches_downstream(
    store: Store,
    db_path: Path,
    tmp_path: Path,
    bad_input_rate: float,
    status: RunState,
    started: list[str],
) -> None:
    api = FakeApi(
        FakeApiSettings(
            rate_limit_rate=0.1, empty_output_rate=0.1, bad_input_rate=bad_input_rate
        )
    )
    downstream = FakeDownstream(tmp_path)
    stop = Event()

    def notify(notification: Notification) -> None:
        downstream.receive(notification)
        stop.set()

    def finish(store: Store, now: float) -> None:
        finish_runs(store, tmp_path, notify, now)

    store.create_run("r1", {str(n): f"input {n}" for n in range(50)}, NOW)
    # Only if something is broken: the test fails instead of running forever.
    emergency_stop = Timer(20, stop.set)
    emergency_stop.start()
    run_worker(
        lambda: Store(db_path),
        api.process,
        finish,
        "w1",
        SETTINGS,
        lambda: NOW,
        Random(1),
        stop,
    )
    emergency_stop.cancel()

    assert store.run_state("r1") is status
    assert downstream.started == started
    assert store.runs_to_notify() == []
    manifest = json.loads((tmp_path / "r1" / "manifest.json").read_text())
    assert manifest["succeeded"] + manifest["failed"] == 50
    reasons = {item["reason"] for item in manifest["failed_items"]}
    assert reasons == ({"bad_input"} if bad_input_rate else set())
