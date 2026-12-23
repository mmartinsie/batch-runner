"""Processes items: claims one, calls the processor and saves what happened."""

import logging
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from random import Random
from threading import Event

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
    retry: RetryPolicy = field(default_factory=RetryPolicy)


def run_worker(
    open_store: Callable[[], Store],
    processor: Processor,
    worker_id: str,
    settings: WorkerSettings,
    clock: Clock,
    rng: Random,
    stop: Event,
) -> None:
    """Process items in parallel slots until `stop` is set, then drain.

    Draining means that no slot takes a new item, and every slot finishes the one it has.
    If a slot breaks, the worker drains and raises the error, so that the platform
    restarts it. Otherwise it would go on with fewer slots and nobody would notice.
    """

    def run_slot(slot: int) -> None:
        slot_id = f"{worker_id}-{slot}"
        try:
            store = open_store()
            try:
                while not stop.is_set():
                    if not process_next(
                        store, processor, slot_id, settings, clock, rng
                    ):
                        stop.wait(settings.poll_seconds)
            finally:
                store.close()
        except Exception:
            logger.exception("slot_broken slot=%s", slot_id)
            stop.set()
            raise

    with ThreadPoolExecutor(max_workers=settings.slots) as pool:
        futures = [pool.submit(run_slot, slot) for slot in range(settings.slots)]
    for future in futures:
        future.result()  # raises the error of a broken slot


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
