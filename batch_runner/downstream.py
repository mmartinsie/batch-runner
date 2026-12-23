"""How we tell the downstream step that a run ended, and a fake one for the demo."""

import json
import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from batch_runner.model import RunState

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Notification:
    run_id: str
    status: RunState
    # Relative to the output folder.
    manifest: str


# Returns when downstream accepted the notification, and raises an error if it did not.
Notifier = Callable[[Notification], None]


class FakeDownstream:
    """Its method `receive` is a Notifier. It shows what a real consumer must do."""

    def __init__(self, output_dir: Path) -> None:
        self._output_dir = output_dir
        self._seen: set[str] = set()
        self.started: list[str] = []

    def receive(self, notification: Notification) -> None:
        run_id = notification.run_id
        # The same notification can arrive twice, see notify_runs.
        if run_id in self._seen:
            logger.info("downstream_ignored_duplicate run=%s", run_id)
            return
        manifest = json.loads((self._output_dir / notification.manifest).read_text())
        if notification.status is RunState.COMPLETED:
            self.started.append(run_id)
            logger.info(
                "downstream_started run=%s items=%d missing=%d",
                run_id,
                manifest["succeeded"],
                manifest["failed"],
            )
        else:
            logger.warning(
                "downstream_not_started run=%s status=%s", run_id, notification.status
            )
        self._seen.add(run_id)
