"""What a person or a log system sees: progress during a run, and a summary at its end."""

import logging
from collections import Counter

from batch_runner.model import ItemState, RunState
from batch_runner.store import Store

logger = logging.getLogger(__name__)


class ProgressLog:
    """Logs one line per running run, at most every `interval_seconds`."""

    def __init__(self, interval_seconds: float) -> None:
        self._interval_seconds = interval_seconds
        self._last_logged_at: float | None = None
        # When this process first saw each run, and how many items had ended by then.
        self._first_seen: dict[str, tuple[float, int]] = {}

    def log(self, store: Store, now: float) -> None:
        last = self._last_logged_at
        if last is not None and now - last < self._interval_seconds:
            return
        self._last_logged_at = now
        for run_id in store.runs_in_state(RunState.RUNNING):
            self._log_run(run_id, store.count_items(run_id), now)

    def _log_run(self, run_id: str, counts: dict[ItemState, int], now: float) -> None:
        ended = counts[ItemState.SUCCEEDED] + counts[ItemState.FAILED]
        started_at, ended_before = self._first_seen.setdefault(run_id, (now, ended))
        # Only the speed since this process started. After a restart, the time in which
        # nothing was running would make the estimate too long.
        ended_here = ended - ended_before
        if ended_here > 0:
            remaining = sum(counts.values()) - ended
            seconds_left = f"{remaining * (now - started_at) / ended_here:.0f}"
        else:
            seconds_left = "unknown"
        # An item is `running` while its API call is in progress.
        logger.info(
            "run_progress run=%s pending=%d running=%d succeeded=%d failed=%d"
            " seconds_left=%s",
            run_id,
            counts[ItemState.PENDING],
            counts[ItemState.RUNNING],
            counts[ItemState.SUCCEEDED],
            counts[ItemState.FAILED],
            seconds_left,
        )


def log_summary(store: Store, run_id: str, now: float) -> None:
    counts = store.count_items(run_id)
    total = sum(counts.values())
    reasons = Counter(reason for _, reason in store.failed_items(run_id))
    failures = ",".join(f"{reason}:{n}" for reason, n in reasons.most_common())
    logger.info(
        "run_ended run=%s status=%s total=%d succeeded=%d failed=%d retries=%d"
        " failures=%s duration_seconds=%.0f",
        run_id,
        store.run_state(run_id),
        total,
        counts[ItemState.SUCCEEDED],
        counts[ItemState.FAILED],
        store.count_attempts(run_id) - total,
        failures or "none",
        now - store.run_created_at(run_id),
    )
