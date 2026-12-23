import signal
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from random import Random
from threading import Barrier

from batch_runner.model import ItemState
from batch_runner.store import ItemStatus, RecoveredItem, Store
from batch_runner.worker import WorkerSettings, process_next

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
