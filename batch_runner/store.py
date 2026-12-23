"""SQLite storage for runs and items. All the SQL of the service is in this file.

The caller always passes the current time (seconds), so tests never wait.
"""

import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from batch_runner.model import ItemState, RunState

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id      TEXT PRIMARY KEY,
    state       TEXT NOT NULL,
    created_at  REAL NOT NULL,
    alerted_at  REAL,
    notified_at REAL
);
CREATE TABLE IF NOT EXISTS items (
    run_id           TEXT NOT NULL REFERENCES runs (run_id),
    item_id          TEXT NOT NULL,
    input            TEXT NOT NULL,
    state            TEXT NOT NULL,
    attempts         INTEGER NOT NULL DEFAULT 0,
    next_attempt_at  REAL NOT NULL,
    lease_owner      TEXT,
    lease_expires_at REAL,
    output           TEXT,
    failure_reason   TEXT,
    PRIMARY KEY (run_id, item_id)
);
CREATE INDEX IF NOT EXISTS items_by_state ON items (state, next_attempt_at);
"""

# How long a connection waits for another writer before it raises an error.
LOCK_TIMEOUT_SECONDS = 30


class RunConflict(Exception):
    """The run already exists with different items."""


class LeaseLost(Exception):
    """The worker no longer holds the item, so its result must not count."""


@dataclass(frozen=True)
class ClaimedItem:
    run_id: str
    item_id: str
    input: str
    worker_id: str
    # With worker_id, this identifies one claim: a worker can claim the same item twice.
    attempt: int


@dataclass(frozen=True)
class RecoveredItem:
    run_id: str
    item_id: str
    attempt: int
    state: ItemState


@dataclass(frozen=True)
class ItemStatus:
    state: ItemState
    attempts: int
    output: str | None
    failure_reason: str | None


class Store:
    """One database connection. Each thread or process opens its own Store."""

    def __init__(self, path: Path) -> None:
        # isolation_level=None: we open every transaction ourselves, see _transaction.
        self._db = sqlite3.connect(
            path, timeout=LOCK_TIMEOUT_SECONDS, isolation_level=None
        )
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode = WAL")
        # No disk sync per commit. A worker crash loses nothing; a power cut can lose the
        # last commits, and then some items are processed again.
        self._db.execute("PRAGMA synchronous = NORMAL")
        self._db.execute("PRAGMA foreign_keys = ON")
        # One transaction, so that a new database needs one disk sync, not one per table.
        self._db.executescript(f"BEGIN IMMEDIATE; {SCHEMA} COMMIT;")

    def close(self) -> None:
        self._db.close()

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        # IMMEDIATE takes the write lock before the first read. Without it, two workers
        # could both see one free slot. In Postgres this needs an advisory lock.
        self._db.execute("BEGIN IMMEDIATE")
        try:
            yield
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        self._db.execute("COMMIT")

    def create_run(self, run_id: str, items: Mapping[str, str], now: float) -> bool:
        """Create a run from {item_id: input}. Return False if it already exists."""
        if not items:
            raise ValueError(f"run {run_id} has no items")
        with self._transaction():
            if self._run_exists(run_id):
                if self._inputs(run_id) != dict(items):
                    raise RunConflict(f"run {run_id} exists with different items")
                return False
            self._db.execute(
                "INSERT INTO runs (run_id, state, created_at) VALUES (?, ?, ?)",
                (run_id, RunState.REQUESTED, now),
            )
            self._db.executemany(
                "INSERT INTO items (run_id, item_id, input, state, next_attempt_at)"
                " VALUES (?, ?, ?, ?, ?)",
                [
                    (run_id, item_id, item_input, ItemState.PENDING, now)
                    for item_id, item_input in items.items()
                ],
            )
            return True

    def claim_item(
        self, worker_id: str, now: float, lease_seconds: float, max_running: int
    ) -> ClaimedItem | None:
        """Take the next item that is due. Return None if none is due or no slot is free."""
        with self._transaction():
            if self._running_items() >= max_running:
                return None
            row = self._db.execute(
                "SELECT run_id, item_id, input, attempts FROM items"
                " WHERE state = ? AND next_attempt_at <= ?"
                " ORDER BY next_attempt_at LIMIT 1",
                (ItemState.PENDING, now),
            ).fetchone()
            if row is None:
                return None
            # The attempt counts from the claim, not from the result, so that a crash
            # uses up an attempt too.
            attempt = row["attempts"] + 1
            self._db.execute(
                "UPDATE items SET state = ?, attempts = ?, lease_owner = ?,"
                " lease_expires_at = ? WHERE run_id = ? AND item_id = ?",
                (
                    ItemState.RUNNING,
                    attempt,
                    worker_id,
                    now + lease_seconds,
                    row["run_id"],
                    row["item_id"],
                ),
            )
            self._db.execute(
                "UPDATE runs SET state = ? WHERE run_id = ? AND state = ?",
                (RunState.RUNNING, row["run_id"], RunState.REQUESTED),
            )
            return ClaimedItem(
                run_id=row["run_id"],
                item_id=row["item_id"],
                input=row["input"],
                worker_id=worker_id,
                attempt=attempt,
            )

    def save_success(self, claim: ClaimedItem, output: str) -> None:
        self._end_claim(
            claim,
            "state = ?, output = ?, failure_reason = NULL",
            (ItemState.SUCCEEDED, output),
        )

    def schedule_retry(
        self, claim: ClaimedItem, reason: str, next_attempt_at: float
    ) -> None:
        self._end_claim(
            claim,
            "state = ?, failure_reason = ?, next_attempt_at = ?",
            (ItemState.PENDING, reason, next_attempt_at),
        )

    def mark_failed(self, claim: ClaimedItem, reason: str) -> None:
        self._end_claim(
            claim, "state = ?, failure_reason = ?", (ItemState.FAILED, reason)
        )

    def _end_claim(
        self, claim: ClaimedItem, changes: str, values: tuple[str | float, ...]
    ) -> None:
        # The check and the change are one statement, so nobody can take the item in
        # between. We do not check the expiry time: if the lease expired but nobody took
        # the item, the result is still good, and rejecting it would repeat the call.
        cursor = self._db.execute(
            f"UPDATE items SET {changes}, lease_owner = NULL, lease_expires_at = NULL"
            " WHERE run_id = ? AND item_id = ?"
            " AND state = ? AND lease_owner = ? AND attempts = ?",
            (
                *values,
                claim.run_id,
                claim.item_id,
                ItemState.RUNNING,
                claim.worker_id,
                claim.attempt,
            ),
        )
        if cursor.rowcount != 1:
            raise LeaseLost(
                f"{claim.worker_id} lost {claim.run_id}/{claim.item_id}"
                f" (attempt {claim.attempt})"
            )

    def renew_leases(
        self, worker_ids: Sequence[str], now: float, lease_seconds: float
    ) -> int:
        """Extend the leases that these workers still hold. Return how many."""
        # The owner is part of the condition, so an item that another worker took in the
        # meantime is not affected.
        marks = ", ".join("?" * len(worker_ids))
        cursor = self._db.execute(
            "UPDATE items SET lease_expires_at = ?"
            f" WHERE state = ? AND lease_owner IN ({marks})",
            (now + lease_seconds, ItemState.RUNNING, *worker_ids),
        )
        return cursor.rowcount

    def recover_expired(self, now: float, max_attempts: int) -> list[RecoveredItem]:
        """Take the items with an expired lease away from their workers.

        They can run again at once: we only need the result, and the idempotency key
        covers an old call that is still in progress. On the last attempt the item fails,
        so that an item that always kills its worker cannot block the run.
        """
        # One statement, so that two workers never recover the same item.
        rows = self._db.execute(
            "UPDATE items SET state = CASE WHEN attempts >= ? THEN ? ELSE ? END,"
            " failure_reason = 'lease_expired', next_attempt_at = ?,"
            " lease_owner = NULL, lease_expires_at = NULL"
            " WHERE state = ? AND lease_expires_at <= ?"
            " RETURNING run_id, item_id, attempts, state",
            (
                max_attempts,
                ItemState.FAILED,
                ItemState.PENDING,
                now,
                ItemState.RUNNING,
                now,
            ),
        ).fetchall()
        return [
            RecoveredItem(
                run_id=row["run_id"],
                item_id=row["item_id"],
                attempt=row["attempts"],
                state=ItemState(row["state"]),
            )
            for row in rows
        ]

    def start_finalizing(self, run_id: str) -> bool:
        """Move the run to finalizing if all its items ended. Return True if it moved."""
        self.run_state(run_id)  # an unknown run is an error, not "not ready yet"
        cursor = self._db.execute(
            "UPDATE runs SET state = ? WHERE run_id = ? AND state = ?"
            " AND NOT EXISTS (SELECT 1 FROM items"
            " WHERE items.run_id = runs.run_id AND items.state IN (?, ?))",
            (
                RunState.FINALIZING,
                run_id,
                RunState.RUNNING,
                ItemState.PENDING,
                ItemState.RUNNING,
            ),
        )
        return cursor.rowcount == 1

    def end_run(self, run_id: str, state: RunState) -> bool:
        """Set the final state. Return False if another worker already did it."""
        cursor = self._db.execute(
            "UPDATE runs SET state = ? WHERE run_id = ? AND state = ?",
            (state, run_id, RunState.FINALIZING),
        )
        return cursor.rowcount == 1

    def runs_in_state(self, state: RunState) -> list[str]:
        rows = self._db.execute(
            "SELECT run_id FROM runs WHERE state = ? ORDER BY created_at", (state,)
        )
        return [row["run_id"] for row in rows]

    def mark_alerted(self, run_id: str, now: float) -> bool:
        """Return True only for the first caller, so that a run alerts once."""
        cursor = self._db.execute(
            "UPDATE runs SET alerted_at = ? WHERE run_id = ? AND alerted_at IS NULL",
            (now, run_id),
        )
        return cursor.rowcount == 1

    def unfinished_runs(self) -> list[str]:
        """Return the runs that downstream did not accept yet, the oldest first."""
        rows = self._db.execute(
            "SELECT run_id FROM runs WHERE notified_at IS NULL ORDER BY created_at"
        )
        return [row["run_id"] for row in rows]

    def count_runs(self) -> int:
        return self._db.execute("SELECT COUNT(*) AS n FROM runs").fetchone()["n"]

    def runs_to_notify(self) -> list[tuple[str, RunState]]:
        """Return (run_id, final state) of the runs that downstream did not accept yet."""
        rows = self._db.execute(
            "SELECT run_id, state FROM runs WHERE state IN (?, ?)"
            " AND notified_at IS NULL ORDER BY created_at",
            (RunState.COMPLETED, RunState.FAILED),
        )
        return [(row["run_id"], RunState(row["state"])) for row in rows]

    def mark_notified(self, run_id: str, now: float) -> None:
        self._db.execute(
            "UPDATE runs SET notified_at = ? WHERE run_id = ?", (now, run_id)
        )

    def outputs(self, run_id: str) -> Iterator[tuple[str, str]]:
        """Return (item_id, output) one by one, because all of them can be a lot."""
        rows = self._db.execute(
            "SELECT item_id, output FROM items WHERE run_id = ? AND state = ?"
            " ORDER BY item_id",
            (run_id, ItemState.SUCCEEDED),
        )
        for row in rows:
            yield row["item_id"], row["output"]

    def failed_items(self, run_id: str) -> list[tuple[str, str]]:
        """Return (item_id, reason) of every failed item."""
        rows = self._db.execute(
            "SELECT item_id, failure_reason FROM items WHERE run_id = ? AND state = ?"
            " ORDER BY item_id",
            (run_id, ItemState.FAILED),
        )
        return [(row["item_id"], row["failure_reason"]) for row in rows]

    def item_status(self, run_id: str, item_id: str) -> ItemStatus:
        row = self._db.execute(
            "SELECT state, attempts, output, failure_reason FROM items"
            " WHERE run_id = ? AND item_id = ?",
            (run_id, item_id),
        ).fetchone()
        if row is None:
            raise KeyError(f"item {run_id}/{item_id} does not exist")
        return ItemStatus(
            state=ItemState(row["state"]),
            attempts=row["attempts"],
            output=row["output"],
            failure_reason=row["failure_reason"],
        )

    def run_state(self, run_id: str) -> RunState:
        row = self._db.execute(
            "SELECT state FROM runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"run {run_id} does not exist")
        return RunState(row["state"])

    def run_created_at(self, run_id: str) -> float:
        row = self._db.execute(
            "SELECT created_at FROM runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"run {run_id} does not exist")
        return row["created_at"]

    def count_attempts(self, run_id: str) -> int:
        row = self._db.execute(
            "SELECT SUM(attempts) AS n FROM items WHERE run_id = ?", (run_id,)
        ).fetchone()
        return row["n"]

    def count_items(self, run_id: str) -> dict[ItemState, int]:
        """Return the number of items in each state, including the states with none."""
        counts = dict.fromkeys(ItemState, 0)
        rows = self._db.execute(
            "SELECT state, COUNT(*) AS n FROM items WHERE run_id = ? GROUP BY state",
            (run_id,),
        )
        for row in rows:
            counts[ItemState(row["state"])] = row["n"]
        return counts

    def _run_exists(self, run_id: str) -> bool:
        row = self._db.execute("SELECT 1 FROM runs WHERE run_id = ?", (run_id,)).fetchone()
        return row is not None

    def _inputs(self, run_id: str) -> dict[str, str]:
        rows = self._db.execute(
            "SELECT item_id, input FROM items WHERE run_id = ?", (run_id,)
        )
        return {row["item_id"]: row["input"] for row in rows}

    def _running_items(self) -> int:
        # Counts every run, because they all share the same API limit. An item with an
        # expired lease still counts: its API call may still be in progress.
        row = self._db.execute(
            "SELECT COUNT(*) AS n FROM items WHERE state = ?", (ItemState.RUNNING,)
        ).fetchone()
        return row["n"]
