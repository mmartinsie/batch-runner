"""Processes items: claims one, calls the processor and saves what happened."""

import logging
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, wait
from contextlib import closing
from dataclasses import dataclass, field
from functools import partial
from random import Random
from threading import Event
from uuid import uuid4

from batch_runner.model import ItemState
from batch_runner.processing import BadInputError, Processor, TemporaryError
from batch_runner.retry import RetryPolicy, next_attempt_at
from batch_runner.store import ClaimedItem, LeaseLost, Store

logger = logging.getLogger(__name__)

Clock = Callable[[], float]


@dataclass(frozen=True)
class WorkerSettings:
    slots: int = 20
    # How long an idle slot waits before it looks for an item again.
    poll_seconds: float = 1.0
    # A little under the API limit of 200: after a hard crash, the API may still be
    # running calls that we no longer count.
    max_running: int = 190
    lease_seconds: float = 120.0
    # A lease survives three missed heartbeats.
    heartbeat_seconds: float = 30.0
    finish_seconds: float = 5.0
    retry: RetryPolicy = field(default_factory=RetryPolicy)


def run_worker(
    open_store: Callable[[], Store],
    processor: Processor,
    finish: Callable[[Store, float], None],
    worker_name: str,
    settings: WorkerSettings,
    clock: Clock,
    rng: Random,
    stop: Event,
) -> None:
    """Process items in parallel slots until `stop` is set, then drain.

    `finish` is called again and again with the current time, to end the runs that have
    no items left.

    Draining means that no slot takes a new item, and every slot finishes the one it has.
    If a thread breaks, the worker drains and raises the error, so that the platform
    restarts it. Otherwise it would go on with fewer slots and nobody would notice.
    """
    # The random part separates this process from a dead one with the same name. Without
    # it, a restarted worker would renew the leases of items that nobody is processing.
    worker_id = f"{worker_name}-{uuid4().hex[:8]}"
    slot_ids = [f"{worker_id}-{slot}" for slot in range(settings.slots)]
    slots_ended = Event()

    def run_slot(store: Store, slot_id: str) -> None:
        while not stop.is_set():
            if not process_next(store, processor, slot_id, settings, clock, rng):
                stop.wait(settings.poll_seconds)

    def run_heartbeat(store: Store) -> None:
        # Ends with the last slot, not with `stop`: a drain can take longer than a lease.
        while True:
            _heartbeat(store, slot_ids, settings, clock())
            if slots_ended.wait(settings.heartbeat_seconds):
                return

    def run_finisher(store: Store) -> None:
        # Not part of the heartbeat: a slow downstream must not delay the renewals.
        while not stop.is_set():
            finish(store, clock())
            stop.wait(settings.finish_seconds)

    def run_thread(thread_name: str, work: Callable[[Store], None]) -> None:
        try:
            with closing(open_store()) as store:
                work(store)
        except Exception:
            logger.exception("thread_broken name=%s", thread_name)
            stop.set()
            raise

    with ThreadPoolExecutor(max_workers=settings.slots + 2) as pool:
        heartbeat = pool.submit(run_thread, f"{worker_id}-heartbeat", run_heartbeat)
        finisher = pool.submit(run_thread, f"{worker_id}-finisher", run_finisher)
        slots = [
            pool.submit(run_thread, slot_id, partial(run_slot, slot_id=slot_id))
            for slot_id in slot_ids
        ]
        try:
            wait(slots)
        finally:
            # Also after an interruption such as Ctrl+C. Otherwise the threads never end.
            stop.set()
            slots_ended.set()
    for future in (heartbeat, finisher, *slots):
        future.result()  # raises the error of a broken thread


def _heartbeat(
    store: Store, slot_ids: list[str], settings: WorkerSettings, now: float
) -> None:
    # Renew first: after a pause (a laptop that slept), this worker keeps its own items.
    store.renew_leases(slot_ids, now, settings.lease_seconds)
    for item in store.recover_expired(now, settings.retry.max_attempts):
        logger.warning(
            "attempt_failed run=%s item=%s attempt=%d reason=lease_expired final=%s",
            item.run_id,
            item.item_id,
            item.attempt,
            item.state is ItemState.FAILED,
        )


def process_next(
    store: Store,
    processor: Processor,
    worker_id: str,
    settings: WorkerSettings,
    clock: Clock,
    rng: Random,
) -> bool:
    """Process one item. Return False if there was nothing to claim.

    Errors from the processor become a retry or a failed item. Errors from the store are
    raised: without the database, the worker cannot do anything useful.
    """
    claim = store.claim_item(
        worker_id, clock(), settings.lease_seconds, settings.max_running
    )
    if claim is None:
        return False
    try:
        try:
            output = _call_processor(processor, claim)
        except Exception as error:
            _record_failure(store, claim, error, settings.retry, clock(), rng)
        else:
            store.save_success(claim, output)
    except LeaseLost as error:
        # Another worker has the item now, so its result is the one that counts.
        logger.warning("result_dropped %s", error)
    return True


def _call_processor(processor: Processor, claim: ClaimedItem) -> str:
    output = processor(claim.input, f"{claim.run_id}/{claim.item_id}")
    if not output.strip():
        raise TemporaryError("empty_output")
    return output


def _record_failure(
    store: Store,
    claim: ClaimedItem,
    error: Exception,
    policy: RetryPolicy,
    now: float,
    rng: Random,
) -> None:
    expected = isinstance(error, TemporaryError | BadInputError)
    reason = str(error) if expected else f"unexpected_{type(error).__name__}"
    retry_at = next_attempt_at(error, claim.attempt, now, policy, rng)
    # The store keeps only the last reason, so this log is the full history of an item.
    logger.log(
        logging.WARNING if expected else logging.ERROR,
        "attempt_failed run=%s item=%s attempt=%d reason=%s final=%s",
        claim.run_id,
        claim.item_id,
        claim.attempt,
        reason,
        retry_at is None,
        exc_info=None if expected else error,
    )
    if retry_at is None:
        store.mark_failed(claim, reason)
    else:
        store.schedule_retry(claim, reason, retry_at)
