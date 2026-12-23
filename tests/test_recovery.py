import signal
import subprocess
import sys
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from queue import Queue
from random import Random
from threading import Barrier, Event

import pytest

from batch_runner.model import ItemState
from batch_runner.processing import Processor
from batch_runner.store import ItemStatus, RecoveredItem, Store
from batch_runner.worker import Clock, WorkerSettings, process_next, run_worker

NOW = 1_000.0
LEASE = 120.0
EXPIRED = NOW + LEASE
SETTINGS = WorkerSettings(lease_seconds=LEASE)


def claim(store: Store, worker_id: str, now: float) -> None:
    assert store.claim_item(worker_id, now, LEASE, max_running=200) is not None


def test_expired_item_returns_and_another_worker_completes_it(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    claim(store, "w1", NOW)

    assert store.recover_expired(EXPIRED, max_attempts=5) == [
        RecoveredItem("r1", "a", attempt=1, state=ItemState.PENDING)
    ]
    assert store.item_status("r1", "a").failure_reason == "lease_expired"

    process_next(store, lambda *_: "result", "w2", SETTINGS, lambda: EXPIRED, Random(1))
    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.SUCCEEDED, attempts=2, output="result", failure_reason=None
    )


def test_item_with_a_valid_lease_is_not_touched(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    claim(store, "w1", NOW)

    assert store.recover_expired(EXPIRED - 1, max_attempts=5) == []
    assert store.item_status("r1", "a").state is ItemState.RUNNING


def test_item_that_always_kills_its_worker_ends_as_failed(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    now = NOW
    states = []
    for _ in range(5):
        claim(store, "w1", now)
        now += LEASE
        [item] = store.recover_expired(now, max_attempts=5)
        states.append(item.state)

    assert states == [ItemState.PENDING] * 4 + [ItemState.FAILED]
    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.FAILED, attempts=5, output=None, failure_reason="lease_expired"
    )


def test_two_workers_recovering_at_once_return_each_item_once(
    store: Store, db_path: Path
) -> None:
    store.create_run("r1", {str(n): "" for n in range(20)}, NOW)
    for _ in range(20):
        claim(store, "w1", NOW)
    barrier = Barrier(2)

    def recover(_: int) -> list[RecoveredItem]:
        own_store = Store(db_path)
        try:
            barrier.wait(timeout=5)
            return own_store.recover_expired(EXPIRED, max_attempts=5)
        finally:
            own_store.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = pool.map(recover, range(2))

    assert len(first) + len(second) == 20
    assert store.count_items("r1")[ItemState.PENDING] == 20


# A worker that gets stuck in the middle of a call, so that the test can kill it there.
STUCK_WORKER = """
import sys, time
from pathlib import Path
from random import Random
from batch_runner.store import Store
from batch_runner.worker import WorkerSettings, process_next

def stuck_call(item_input, key):
    print("in the call", flush=True)
    time.sleep(60)

settings = WorkerSettings(lease_seconds=float(sys.argv[3]))
now = float(sys.argv[2])
process_next(Store(Path(sys.argv[1])), stuck_call, "w1", settings, lambda: now, Random(1))
"""


def test_item_survives_a_killed_worker_process(store: Store, db_path: Path) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    args = [sys.executable, "-c", STUCK_WORKER, str(db_path), str(NOW), str(LEASE)]
    project = Path(__file__).parent.parent
    with subprocess.Popen(args, stdout=subprocess.PIPE, text=True, cwd=project) as worker:
        try:
            assert worker.stdout is not None
            assert worker.stdout.readline() == "in the call\n"
        finally:
            worker.kill()
    assert worker.returncode == -signal.SIGKILL
    assert store.item_status("r1", "a").state is ItemState.RUNNING

    assert len(store.recover_expired(EXPIRED, max_attempts=5)) == 1
    process_next(store, lambda *_: "result", "w2", SETTINGS, lambda: EXPIRED, Random(1))

    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.SUCCEEDED, attempts=2, output="result", failure_reason=None
    )


def test_renewal_cannot_take_an_item_back(store: Store) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    claim(store, "w1", NOW)
    store.recover_expired(EXPIRED, max_attempts=5)
    assert store.renew_leases(["w1"], EXPIRED, LEASE) == 0

    claim(store, "w2", EXPIRED)
    assert store.renew_leases(["w1"], EXPIRED + 60, LEASE) == 0
    # The lease of w2 still ends at its own time.
    assert len(store.recover_expired(EXPIRED + LEASE, max_attempts=5)) == 1


ONE_SLOT = WorkerSettings(
    slots=1, poll_seconds=0.001, lease_seconds=LEASE, heartbeat_seconds=0.001
)


def run_one_slot(
    open_store: Callable[[], Store],
    processor: Processor,
    stop: Event,
    clock: Clock = lambda: NOW,
) -> None:
    run_worker(
        open_store, processor, lambda *_: None, "w1", ONE_SLOT, clock, Random(1), stop
    )


@pytest.mark.parametrize("draining", [False, True], ids=["normal", "draining"])
def test_call_longer_than_the_lease_keeps_its_item(
    store: Store, db_path: Path, draining: bool
) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    now = NOW
    stop = Event()
    renewed_at: Queue[float] = Queue()

    class WatchedStore(Store):
        def renew_leases(self, worker_ids, now, lease_seconds):  # type: ignore[no-untyped-def]
            count = super().renew_leases(worker_ids, now, lease_seconds)
            renewed_at.put(now)
            return count

    def slow_call(item_input: str, key: str) -> str:
        nonlocal now
        if draining:
            stop.set()
        try:
            for _ in range(5):  # 5 minutes, with a lease of 2
                now += 60
                # Wait for a heartbeat at the new time, but not forever.
                assert any(renewed_at.get(timeout=5) == now for _ in range(1_000))
            return "result"
        finally:
            stop.set()

    run_one_slot(lambda: WatchedStore(db_path), slow_call, stop, clock=lambda: now)
    assert store.item_status("r1", "a") == ItemStatus(
        ItemState.SUCCEEDED, attempts=1, output="result", failure_reason=None
    )


def test_running_worker_picks_up_the_item_of_a_dead_one(
    store: Store, db_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store.create_run("r1", {"a": ""}, NOW)
    # The dead worker had the same name, as after a restart.
    claim(store, "w1-0", NOW)
    stop = Event()

    def processor(item_input: str, key: str) -> str:
        stop.set()
        return "result"

    run_one_slot(lambda: Store(db_path), processor, stop, clock=lambda: EXPIRED)
    assert store.item_status("r1", "a").state is ItemState.SUCCEEDED
    assert "reason=lease_expired" in caplog.text


def test_each_start_of_a_worker_uses_a_new_id(db_path: Path) -> None:
    seen: list[str] = []

    class WatchedStore(Store):
        def renew_leases(self, worker_ids, now, lease_seconds):  # type: ignore[no-untyped-def]
            seen.extend(worker_ids)
            return super().renew_leases(worker_ids, now, lease_seconds)

    for _ in range(2):
        stop = Event()
        stop.set()  # one heartbeat, and then the worker ends
        run_one_slot(lambda: WatchedStore(db_path), lambda *_: "", stop)
    assert len(set(seen)) == 2


def test_broken_heartbeat_stops_the_worker_with_an_error(db_path: Path) -> None:
    class BrokenStore(Store):
        def renew_leases(self, *args: object) -> int:
            raise OSError("disk is gone")

    with pytest.raises(OSError, match="disk is gone"):
        run_one_slot(lambda: BrokenStore(db_path), lambda *_: "", Event())
