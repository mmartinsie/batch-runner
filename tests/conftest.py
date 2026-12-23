import shutil
from collections.abc import Iterator
from pathlib import Path

import pytest

from batch_runner.store import Store


@pytest.fixture(scope="session")
def empty_db(tmp_path_factory: pytest.TempPathFactory) -> Path:
    path = tmp_path_factory.mktemp("template") / "empty.db"
    Store(path).close()
    return path


@pytest.fixture
def db_path(tmp_path: Path, empty_db: Path) -> Path:
    # Creating a database waits for the disk, and copying one does not.
    return Path(shutil.copy(empty_db, tmp_path / "test.db"))


@pytest.fixture
def store(db_path: Path) -> Iterator[Store]:
    store = Store(db_path)
    yield store
    store.close()
