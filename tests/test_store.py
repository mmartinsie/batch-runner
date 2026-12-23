import shutil
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest

from batch_runner.model import ItemState, RunState
from batch_runner.store import ClaimedItem, RunConflict, Store

NOW = 1_000.0


@pytest.fixture(scope="session")
def empty_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("template") / "empty.db"
    Store(path).close()
    return path


@pytest.fixture
def db_path(tmp_path: Path, empty_db: Path) -> Path:
    # Creating a database waits for the disk, and copying one does not.
    return Path(shutil.copy(empty_db, tmp_path / "test.db"))


@pytest.fixture
def store(db_path: Path) -> Iterator[Store]:
    store = Store(db_path)
    yield store
    store.close()


def claim(
    store: Store, worker_id: str = "w1", now: float = NOW, max_running: int = 200
) -> ClaimedItem | None:
    return store.claim_item(worker_id, now, lease_seconds=120, max_running=max_running)


def test_claim_returns_the_item_and_starts_the_run(store: Store) -> None:
    store.create_run("r1", {"a": "input a"}, NOW)
    assert store.run_state("r1") is RunState.REQUESTED

    assert claim(store) == ClaimedItem("r1", "a", "input a", worker_id="w1", attempt=1)
    assert store.run_state("r1") is RunState.RUNNING
    assert claim(store) is None


def test_requesting_the_same_run_twice_keeps_its_progress(store: Store) -> None:
    items = {"a": "input a", "b": "input b"}
    assert store.create_run("r1", items, NOW) is True
    claim(store)

    assert store.create_run("r1", items, NOW + 60) is False
    assert store.run_state("r1") is RunState.RUNNING
    counts = store.count_items("r1")
    assert counts[ItemState.RUNNING] == 1
    assert counts[ItemState.PENDING] == 1


def test_same_run_id_with_different_items_is_rejected(store: Store) -> None:
    store.create_run("r1", {"a": "input a"}, NOW)
    with pytest.raises(RunConflict):
        store.create_run("r1", {"a": "changed"}, NOW)
    # The store still works, so the failed request did not leave a transaction open.
    assert claim(store) is not None


def test_run_without_items_is_rejected(store: Store) -> None:
    with pytest.raises(ValueError):
        store.create_run("r1", {}, NOW)


def test_two_workers_cannot_take_the_last_slot(store: Store, db_path: Path) -> None:
    store.create_run("r1", {"a": "", "b": ""}, NOW)
    barrier = Barrier(2)

    def compete(worker_id: str) -> ClaimedItem | None:
        own_store = Store(db_path)
        try:
            barrier.wait(timeout=5)
            return claim(own_store, worker_id, max_running=1)
        finally:
            own_store.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(compete, ["w1", "w2"]))

    assert results.count(None) == 1
    assert store.count_items("r1")[ItemState.RUNNING] == 1


def test_limit_counts_running_items_of_all_runs(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    store.create_run("r2", {"b": "", "c": ""}, NOW + 1)

    first = claim(store, now=NOW + 1, max_running=2)
    second = claim(store, now=NOW + 1, max_running=2)
    assert first is not None and first.run_id == "r1"
    assert second is not None and second.run_id == "r2"
    assert claim(store, now=NOW + 1, max_running=2) is None


def test_item_is_not_claimed_before_its_next_attempt_time(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    assert claim(store, now=NOW - 1) is None
    assert claim(store, now=NOW) is not None


def test_state_survives_a_restart(db_path: Path) -> None:
    before = Store(db_path)
    before.create_run("r1", {"a": "", "b": ""}, NOW)
    claim(before)
    before.close()

    after = Store(db_path)
    assert after.run_state("r1") is RunState.RUNNING
    assert after.count_items("r1")[ItemState.RUNNING] == 1
    assert after.count_items("r1")[ItemState.PENDING] == 1
    after.close()
