import json
from collections.abc import Iterator
from pathlib import Path

import pytest

from batch_runner.downstream import FakeDownstream, Notification
from batch_runner.finish import finalize_runs, notify_runs, write_whole_file
from batch_runner.model import RunState
from batch_runner.store import Store

NOW = 1_000.0


def manifest_path(output_dir: Path, run_id: str) -> Path:
    return output_dir / run_id / "manifest.json"


def end_items(store: Store, succeeded: int, failed: int) -> None:
    """Create run r1 and bring all its items to their end."""
    total = succeeded + failed
    store.create_run("r1", {f"{n:03}": "" for n in range(total)}, NOW)
    for n in range(total):
        item = store.claim_item("w1", NOW, lease_seconds=120, max_running=200)
        assert item is not None
        if n < failed:
            store.mark_failed(item, "bad_input")
        else:
            store.save_success(item, f"output {item.item_id}")


@pytest.mark.parametrize(
    ("failed", "expected"),
    [(1, RunState.COMPLETED), (2, RunState.FAILED)],
    ids=["at_the_limit", "over_the_limit"],
)
def test_run_ends_with_outputs_and_manifest(
    store: Store, tmp_path: Path, failed: int, expected: RunState
) -> None:
    end_items(store, succeeded=200 - failed, failed=failed)
    finalize_runs(store, tmp_path, NOW)

    assert store.run_state("r1") is expected
    manifest = json.loads(manifest_path(tmp_path, "r1").read_text())
    failed_items = manifest.pop("failed_items")
    assert manifest == {
        "run_id": "r1",
        "status": expected.value,
        "total": 200,
        "succeeded": 200 - failed,
        "failed": failed,
        "outputs": "r1/outputs.jsonl",
    }
    assert [item["reason"] for item in failed_items] == ["bad_input"] * failed

    lines = (tmp_path / manifest["outputs"]).read_text().splitlines()
    outputs = {row["item_id"]: row["output"] for row in map(json.loads, lines)}
    assert len(outputs) == 200 - failed
    assert all(output == f"output {item_id}" for item_id, output in outputs.items())
    assert not outputs.keys() & {item["item_id"] for item in failed_items}


def test_run_with_open_items_is_left_alone(store: Store, tmp_path: Path) -> None:
    store.create_run("r1", {"a": "", "b": ""}, NOW)
    item = store.claim_item("w1", NOW, lease_seconds=120, max_running=200)
    assert item is not None
    store.save_success(item, "output")
    finalize_runs(store, tmp_path, NOW)

    assert store.run_state("r1") is RunState.RUNNING
    assert not manifest_path(tmp_path, "r1").exists()


def test_crash_before_the_final_state_is_repaired_by_the_next_pass(
    store: Store, db_path: Path, tmp_path: Path
) -> None:
    class CrashingStore(Store):
        def end_run(self, run_id: str, state: RunState) -> bool:
            raise OSError("crash")

    end_items(store, succeeded=2, failed=1)
    crashing = CrashingStore(db_path)
    with pytest.raises(OSError, match="crash"):
        finalize_runs(crashing, tmp_path, NOW)
    crashing.close()
    assert store.run_state("r1") is RunState.FINALIZING
    first_manifest = manifest_path(tmp_path, "r1").read_bytes()

    finalize_runs(store, tmp_path, NOW)
    assert store.run_state("r1") is RunState.FAILED
    assert manifest_path(tmp_path, "r1").read_bytes() == first_manifest


def test_interrupted_write_leaves_the_old_file_and_no_rest(tmp_path: Path) -> None:
    path = tmp_path / "r1" / "outputs.jsonl"
    write_whole_file(path, ["old"])

    def interrupted() -> Iterator[str]:
        yield "half of the new"
        raise OSError("disk is full")

    with pytest.raises(OSError, match="disk is full"):
        write_whole_file(path, interrupted())
    assert path.read_text() == "old"
    assert list(path.parent.iterdir()) == [path]


def test_downstream_is_told_only_when_the_manifest_exists(
    store: Store, tmp_path: Path
) -> None:
    received = []

    def notify(notification: Notification) -> None:
        manifest = json.loads((tmp_path / notification.manifest).read_text())
        received.append((notification.run_id, notification.status, manifest["status"]))

    end_items(store, succeeded=1, failed=0)
    store.start_finalizing("r1")
    notify_runs(store, notify, NOW)
    assert received == []

    finalize_runs(store, tmp_path, NOW)
    notify_runs(store, notify, NOW)
    notify_runs(store, notify, NOW)
    assert received == [("r1", RunState.COMPLETED, "completed")]


def test_rejected_notification_is_sent_again_and_does_not_block_other_runs(
    store: Store, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    end_items(store, succeeded=1, failed=0)
    store.create_run("r2", {"a": ""}, NOW + 1)
    item = store.claim_item("w1", NOW + 1, lease_seconds=120, max_running=200)
    assert item is not None
    store.save_success(item, "output")
    finalize_runs(store, tmp_path, NOW)
    accepted = []
    rejections = 2

    def notify(notification: Notification) -> None:
        nonlocal rejections
        if notification.run_id == "r1" and rejections > 0:
            rejections -= 1
            raise ConnectionError("downstream is not available")
        accepted.append(notification.run_id)

    for _ in range(4):
        notify_runs(store, notify, NOW)
    assert accepted == ["r2", "r1"]
    assert caplog.text.count("notification_rejected run=r1") == 2


def test_repeated_notification_starts_downstream_once(
    store: Store, db_path: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    class CrashingStore(Store):
        def mark_notified(self, run_id: str, now: float) -> None:
            raise OSError("crash")

    caplog.set_level("INFO")
    downstream = FakeDownstream(tmp_path)
    end_items(store, succeeded=1, failed=0)
    finalize_runs(store, tmp_path, NOW)
    crashing = CrashingStore(db_path)
    with pytest.raises(OSError, match="crash"):
        notify_runs(crashing, downstream.receive, NOW)
    crashing.close()

    notify_runs(store, downstream.receive, NOW)
    assert "downstream_ignored_duplicate" in caplog.text
    assert downstream.started == ["r1"]
    assert store.runs_to_notify() == []


def test_downstream_does_not_start_when_the_status_is_failed(
    store: Store, tmp_path: Path
) -> None:
    downstream = FakeDownstream(tmp_path)
    end_items(store, succeeded=1, failed=1)
    finalize_runs(store, tmp_path, NOW)
    notify_runs(store, downstream.receive, NOW)

    assert downstream.started == []
    assert store.runs_to_notify() == []  # it was told, and it accepted


def test_stop_between_manifest_and_notification_continues_after_a_restart(
    db_path: Path, tmp_path: Path
) -> None:
    downstream = FakeDownstream(tmp_path)
    before = Store(db_path)
    end_items(before, succeeded=1, failed=0)
    finalize_runs(before, tmp_path, NOW)
    before.close()
    assert manifest_path(tmp_path, "r1").exists()
    assert downstream.started == []

    after = Store(db_path)
    finalize_runs(after, tmp_path, NOW)
    notify_runs(after, downstream.receive, NOW)
    assert downstream.started == ["r1"]
    assert after.runs_to_notify() == []
    after.close()


def fail_next(store: Store) -> None:
    item = store.claim_item("w1", NOW, lease_seconds=120, max_running=200)
    assert item is not None
    store.mark_failed(item, "bad_input")


def test_alert_comes_once_and_the_run_goes_on(
    store: Store, db_path: Path, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {str(n): "" for n in range(200)}, NOW)
    fail_next(store)
    finalize_runs(store, tmp_path, NOW)
    assert "failure_limit_passed" not in caplog.text  # exactly 0.5%

    fail_next(store)
    other_worker = Store(db_path)
    for each in (store, other_worker, store):
        finalize_runs(each, tmp_path, NOW)
    other_worker.close()
    assert caplog.text.count("failure_limit_passed run=r1 total=200 failed=2") == 1
    assert store.run_state("r1") is RunState.RUNNING
    assert store.claim_item("w1", NOW, lease_seconds=120, max_running=200) is not None


def test_alert_comes_also_when_the_last_items_pass_the_limit(
    store: Store, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    end_items(store, succeeded=1, failed=1)
    store.start_finalizing("r1")  # by another worker, before this pass
    finalize_runs(store, tmp_path, NOW)
    assert caplog.text.count("failure_limit_passed") == 1
