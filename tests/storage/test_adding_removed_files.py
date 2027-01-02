"""Put a file back into a Store which once held it, and no longer does."""

from __future__ import annotations

import io
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.storage.api import ReplicaState
from LiuXin_alpha.storage.api.errors import StorageAlreadyExists
from LiuXin_alpha.storage.durable_manager import StorageManager
from LiuXin_alpha.storage.stores import FilesystemStore
from tests.databases.caches.test_metadata_api import metadata_db as db
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)

__all__ = ["db", "metadata_template"]
BOOK = b"a book which comes back"


class Shelves:
    """Two Stores which both hold one book."""

    def __init__(self, database: Any, root: Path) -> None:
        self.root = root
        self.main = FilesystemStore(root / "main", name="main")
        self.spare = FilesystemStore(root / "spare", name="spare")
        self.manager = StorageManager(
            db=database,
            stores=(self.main, self.spare),
            default_store_ref=self.main.store_ref,
        )
        added = self.manager.ingest_stream(io.BytesIO(BOOK))
        self.asset = added.asset_record.digital_asset_id
        self.manager.replicate_digital_asset(
            self.asset, destination_store_ref=self.spare.store_ref
        )

    def held(self) -> list[Any]:
        """List what is recorded in the main Store."""
        return list(self.manager.iter_replica_records(store_ref=self.main.store_ref))

    def files(self) -> list[Path]:
        """List what really is in the main Store."""
        return [path for path in (self.root / "main").rglob("*") if path.is_file()]

    def put_back(self, how: str) -> Any:
        """Add the book again, or copy it back from the other Store."""
        if how == "add":
            return self.manager.ingest_stream(io.BytesIO(BOOK)).replica_record
        return self.manager.replicate_digital_asset(
            self.asset, destination_store_ref=self.main.store_ref
        )


@pytest.fixture
def shelves(db: Any, tmp_path: Path) -> Shelves:
    return Shelves(db, tmp_path)


@pytest.mark.parametrize("how", ["add", "copy"])
@pytest.mark.parametrize("bytes_go", [True, False], ids=["deleted", "left behind"])
def test_a_removed_file_can_come_back(
    shelves: Shelves, how: str, bytes_go: bool
) -> None:
    [first] = shelves.held()
    shelves.manager.remove_replica(first.replica_id, delete_bytes=bytes_go)
    assert [record.state for record in shelves.held()] == [ReplicaState.DELETED]
    assert len(shelves.files()) == (0 if bytes_go else 1)
    shelves.put_back(how)
    # It is a new copy. What is still asked about the old one doesn't reach it.
    [again] = shelves.held()
    assert again.replica_id != first.replica_id
    assert again.state is ReplicaState.VERIFIED and again.location == first.location
    assert [path.read_bytes() for path in shelves.files()] == [BOOK]
    # And once more, since emptying a Store may happen twice.
    shelves.manager.remove_replica(again.replica_id)
    assert shelves.put_back(how).state is ReplicaState.VERIFIED


@pytest.mark.parametrize("how", ["add", "copy"])
@pytest.mark.parametrize(
    "other", [b"short", BOOK[::-1]], ids=["other size", "other bytes"]
)
def test_something_else_in_its_place_is_never_used_or_overwritten(
    shelves: Shelves, how: str, other: bytes
) -> None:
    [first] = shelves.held()
    shelves.manager.remove_replica(first.replica_id, delete_bytes=False)
    [path] = shelves.files()
    path.chmod(0o600)
    path.write_bytes(other)
    with pytest.raises(StorageAlreadyExists):
        shelves.put_back(how)
    assert path.read_bytes() == other
    assert [record.state for record in shelves.held()] == [ReplicaState.DELETED]
