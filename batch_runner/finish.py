"""The end of a run: writes the outputs and the manifest, and sets the final state.

Every step is safe to repeat, because a worker can stop between any two of them. Two
workers can also do the same step at the same time: they write the same content.
"""

import json
import logging
from collections.abc import Iterable
from pathlib import Path
from tempfile import NamedTemporaryFile

from batch_runner.model import ItemState, RunState, final_run_state
from batch_runner.store import Store

logger = logging.getLogger(__name__)


def finalize_runs(store: Store, output_dir: Path) -> None:
    for run_id in store.runs_in_state(RunState.RUNNING):
        store.start_finalizing(run_id)
    # Includes the runs that another worker left in the middle of this step.
    for run_id in store.runs_in_state(RunState.FINALIZING):
        _finalize(store, run_id, output_dir)


def manifest_path(output_dir: Path, run_id: str) -> Path:
    return output_dir / run_id / "manifest.json"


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
        manifest_path(output_dir, run_id), [json.dumps(manifest, indent=2) + "\n"]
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
