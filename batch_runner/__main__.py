"""The demo: requests a run of small items and works until downstream has the result.

Stop it at any moment and start it again: it continues the same run.
"""

import argparse
import logging
import signal
import time
from pathlib import Path
from random import Random
from threading import Event
from types import FrameType

from batch_runner.downstream import FakeDownstream, Notification
from batch_runner.fake_api import FakeApi, FakeApiSettings
from batch_runner.finish import finish_runs
from batch_runner.report import ProgressLog
from batch_runner.retry import RetryPolicy
from batch_runner.store import Store
from batch_runner.worker import WorkerSettings, run_worker

logger = logging.getLogger("batch_runner")

# About 1% timeouts (the calls over 0.495 s), 2% rate limits and a few bad items.
DEMO_API = FakeApiSettings(
    min_seconds=0.1,
    max_seconds=0.5,
    timeout_seconds=0.495,
    rate_limit_rate=0.02,
    empty_output_rate=0.005,
    bad_input_rate=0.002,
)


def main() -> None:
    args = _parse_args()
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    stop = Event()
    _drain_on_signals(stop)

    args.data_dir.mkdir(parents=True, exist_ok=True)
    db_path = args.data_dir / "state.db"
    output_dir = args.data_dir / "output"
    store = Store(db_path)
    run_id = _continue_or_request_run(store, args.items)
    downstream = FakeDownstream(output_dir)
    progress = ProgressLog(interval_seconds=2)

    def notify(notification: Notification) -> None:
        downstream.receive(notification)
        if notification.run_id == run_id:
            stop.set()

    def finish(store: Store, now: float) -> None:
        progress.log(store, now)
        finish_runs(store, output_dir, notify, now)

    run_worker(
        lambda: Store(db_path),
        FakeApi(DEMO_API).process,
        finish,
        "demo",
        WorkerSettings(
            poll_seconds=0.1,
            lease_seconds=args.lease_seconds,
            heartbeat_seconds=args.lease_seconds / 5,
            finish_seconds=0.5,
            retry=RetryPolicy(first_delay_seconds=0.5),
        ),
        time.time,
        Random(),
        stop,
    )
    if run_id in store.unfinished_runs():
        logger.warning("run_unfinished run=%s: start again to continue it", run_id)
    store.close()


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="batch_runner", description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("data"))
    parser.add_argument("--items", type=int, default=1_000, help="items of a new run")
    parser.add_argument("--lease-seconds", type=float, default=5.0)
    return parser.parse_args()


def _drain_on_signals(stop: Event) -> None:
    def drain(signal_number: int, frame: FrameType | None) -> None:
        logger.info("drain_started signal=%s", signal.Signals(signal_number).name)
        stop.set()

    signal.signal(signal.SIGTERM, drain)
    signal.signal(signal.SIGINT, drain)


def _continue_or_request_run(store: Store, items: int) -> str:
    unfinished = store.unfinished_runs()
    if unfinished:
        logger.info("run_continued run=%s", unfinished[0])
        return unfinished[0]
    run_id = f"demo-{store.count_runs() + 1}"
    inputs = {f"item-{n:05}": f"input {n}" for n in range(items)}
    store.create_run(run_id, inputs, time.time())
    logger.info("run_requested run=%s items=%d", run_id, items)
    return run_id


if __name__ == "__main__":
    main()
