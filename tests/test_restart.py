"""Stops the real program in the middle of a run and starts it again."""

import json
import signal
import subprocess
import sys
import time
from pathlib import Path

import pytest

from batch_runner.model import ItemState, RunState
from batch_runner.store import Store

PROJECT = Path(__file__).parent.parent


def start(data_dir: Path) -> subprocess.Popen[str]:
    # A short lease, so that the test does not wait 5 seconds after a hard kill.
    options = ["--data-dir", str(data_dir), "--items", "60", "--lease-seconds", "1"]
    return subprocess.Popen(
        [sys.executable, "-m", "batch_runner", *options],
        cwd=PROJECT,
        stderr=subprocess.PIPE,
        text=True,
    )


def wait_for_calls_in_progress(store: Store) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if store.count_runs() and store.count_items("demo-1")[ItemState.RUNNING]:
            return
        time.sleep(0.01)
    pytest.fail("the program did not start any item")


@pytest.mark.parametrize("stop_signal", [signal.SIGTERM, signal.SIGKILL])
def test_restart_continues_the_same_run(
    tmp_path: Path, stop_signal: signal.Signals
) -> None:
    store = Store(tmp_path / "state.db")
    first = start(tmp_path)
    try:
        wait_for_calls_in_progress(store)
    finally:
        first.send_signal(stop_signal)
    _, first_log = first.communicate(timeout=20)

    stopped = store.count_items("demo-1")
    assert stopped[ItemState.PENDING] > 0, "the run ended before the signal"
    if stop_signal is signal.SIGTERM:
        assert first.returncode == 0, first_log
        assert stopped[ItemState.RUNNING] == 0
    else:
        assert first.returncode == -signal.SIGKILL
        assert stopped[ItemState.RUNNING] > 0

    second = start(tmp_path)
    try:
        _, second_log = second.communicate(timeout=20)
    finally:
        second.kill()
    assert second.returncode == 0, second_log
    assert "run_continued run=demo-1" in second_log
    assert store.count_runs() == 1
    assert store.run_state("demo-1") is RunState.COMPLETED
    assert "downstream_started" not in first_log
    assert second_log.count("downstream_started run=demo-1") == 1
    manifest = json.loads((tmp_path / "output/demo-1/manifest.json").read_text())
    assert manifest["succeeded"] == 60
    store.close()
