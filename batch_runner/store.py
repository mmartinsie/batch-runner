"""SQLite storage for runs and items. All the SQL of the service is in this file.

The caller always passes the current time (seconds), so tests never wait.
"""

import sqlite3
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from batch_runner.model import ItemState, RunState

SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    run_id      TEXT PRIMARY KEY,
    state       TEXT NOT NULL,
    created_at  REAL NOT NULL,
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


@dataclass(frozen=True)
class ClaimedItem:
    run_id: str
    item_id: str
    input: str
    worker_id: str
    # With worker_id, this identifies one claim: a worker can claim the same item twice.
    attempt: int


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

    def run_state(self, run_id: str) -> RunState:
        row = self._db.execute(
            "SELECT state FROM runs WHERE run_id = ?", (run_id,)
        ).fetchone()
        if row is None:
            raise KeyError(f"run {run_id} does not exist")
        return RunState(row["state"])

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
