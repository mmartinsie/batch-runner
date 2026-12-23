"""The end of a run: writes the outputs and the manifest, and tells downstream.

Every step is safe to repeat, because a worker can stop between any two of them. Two
workers can also do the same step at the same time: they write the same content.
"""

import json
import logging
from collections.abc import Iterable
from pathlib import Path
from tempfile import NamedTemporaryFile

from batch_runner.downstream import Notification, Notifier
from batch_runner.model import ItemState, RunState, final_run_state, is_over_failure_limit
from batch_runner.store import Store

logger = logging.getLogger(__name__)


def finish_runs(store: Store, output_dir: Path, notify: Notifier, now: float) -> None:
    """One pass of the finisher over all the runs."""
    finalize_runs(store, output_dir, now)
    notify_runs(store, notify, now)


def finalize_runs(store: Store, output_dir: Path, now: float) -> None:
    for run_id in store.runs_in_state(RunState.RUNNING):
        _alert_over_limit(store, run_id, now)
        store.start_finalizing(run_id)
    # Includes the runs that another worker left in the middle of this step.
    for run_id in store.runs_in_state(RunState.FINALIZING):
        # Again, because the last items can fail after the check above.
        _alert_over_limit(store, run_id, now)
        _finalize(store, run_id, output_dir)


def _alert_over_limit(store: Store, run_id: str, now: float) -> None:
    counts = store.count_items(run_id)
    total, failed = sum(counts.values()), counts[ItemState.FAILED]
    if is_over_failure_limit(total, failed) and store.mark_alerted(run_id, now):
        # A crash before this line loses the alert. In production it comes from metrics.
        logger.error(
            "failure_limit_passed run=%s total=%d failed=%d", run_id, total, failed
        )


def notify_runs(store: Store, notify: Notifier, now: float) -> None:
    """Tell downstream about every ended run that it did not accept yet."""
    for run_id, state in store.runs_to_notify():
        try:
            notify(Notification(run_id, state, manifest=_manifest_name(run_id)))
        except Exception:
            # Not raised: the run stays in the list, so the next pass tries again, and
            # one rejected run does not hold back the others.
            logger.exception("notification_rejected run=%s", run_id)
            continue
        # After the call, not before. A crash between the two sends the notification
        # twice, which downstream can ignore. The other order could lose it.
        store.mark_notified(run_id, now)
        logger.info("downstream_notified run=%s status=%s", run_id, state)


def _manifest_name(run_id: str) -> str:
    return f"{run_id}/manifest.json"


def _finalize(store: Store, run_id: str, output_dir: Path) -> None:
    counts = store.count_items(run_id)
    total = sum(counts.values())
    failed = counts[ItemState.FAILED]
    state = final_run_state(total, failed)
    outputs = f"{run_id}/outputs.jsonl"
    write_whole_file(
        output_dir / outputs,
        (
            json.dumps({"item_id": item_id, "output": output}) + "\n"
            for item_id, output in store.outputs(run_id)
        ),
    )
    # No time or worker name here: a repeated step must write the same manifest.
    manifest = {
        "run_id": run_id,
        "status": state,
        "total": total,
        "succeeded": counts[ItemState.SUCCEEDED],
        "failed": failed,
        "outputs": outputs,
        "failed_items": [
            {"item_id": item_id, "reason": reason}
            for item_id, reason in store.failed_items(run_id)
        ],
    }
    write_whole_file(
        output_dir / _manifest_name(run_id), [json.dumps(manifest, indent=2) + "\n"]
    )
    # Last, so that a run with a final state always has its files.
    if store.end_run(run_id, state):
        logger.info(
            "run_ended run=%s status=%s total=%d failed=%d", run_id, state, total, failed
        )


def write_whole_file(path: Path, chunks: Iterable[str]) -> None:
    """Write a file so that a reader sees all of it or nothing."""
    path.parent.mkdir(parents=True, exist_ok=True)
    # The temporary name is unique, because two workers can write the same file.
    with NamedTemporaryFile(
        "w", encoding="utf-8", dir=path.parent, suffix=".tmp", delete=False
    ) as file:
        temporary = Path(file.name)
        try:
            file.writelines(chunks)
        except BaseException:
            temporary.unlink()
            raise
    temporary.replace(path)
