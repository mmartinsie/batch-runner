import json
from collections.abc import Iterator
from pathlib import Path

import pytest

from batch_runner.finish import finalize_runs, manifest_path, write_whole_file
from batch_runner.model import RunState
from batch_runner.store import Store

NOW = 1_000.0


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
    finalize_runs(store, tmp_path)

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
    finalize_runs(store, tmp_path)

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
        finalize_runs(crashing, tmp_path)
    crashing.close()
    assert store.run_state("r1") is RunState.FINALIZING
    first_manifest = manifest_path(tmp_path, "r1").read_bytes()

    finalize_runs(store, tmp_path)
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
