"""Put a lost file back in the Store it was lost from, and nothing else.

Each case uses real folders and a real catalogue. A copy counts as lost only when a fresh
look finds nothing there: a damaged copy, or a Store which can't be looked at, is left alone.
"""

import os
from uuid import uuid4

import pytest

from LiuXin_alpha.storage import api
from LiuXin_alpha.storage.durable_manager import StorageManager
from LiuXin_alpha.storage.stores import FilesystemStore
from LiuXin_alpha.storage.workflows.recreation import restore_asset

BYTES = b"the only words"
STATE = api.ReplicaState


class Shelves:
    """Two folders which should hold the same book."""

    def __init__(self, db, root):
        for name in ("main", "spare"):
            (root / name).mkdir()
        self.main = FilesystemStore(root / "main")
        self.spare = FilesystemStore(root / "spare")
        self.manager = StorageManager(
            db=db, stores=(self.main, self.spare), default_store_ref=self.main.store_ref
        )
        self.manager.ingest_bytes(
            b"another book", preferred_store_ref=self.spare.store_ref
        )
        self.asset = self.manager.ingest_bytes(BYTES).asset_record.digital_asset_id

    def copy(self, mode=api.ReplicaMode.ACTIVE):
        return self.manager.replicate_digital_asset(
            self.asset, destination_store_ref=self.spare.store_ref, mode=mode
        )

    def path(self, replica):
        roots = {self.main.store_ref: self.main, self.spare.store_ref: self.spare}
        return roots[replica.location.store_ref].root_path / replica.location.key

    def lose(self, replica):
        path = self.path(replica)
        os.chmod(path, 0o600)
        path.unlink()

    def restore(self):
        return restore_asset(self.manager, self.asset, destination=self.spare.store_ref)

    def spares(self):
        return list(
            self.manager.iter_replica_records(
                digital_asset_id=self.asset, store_ref=self.spare.store_ref
            )
        )


@pytest.fixture
def shelves(db, tmp_path):
    return Shelves(db, tmp_path)


@pytest.mark.parametrize("noticed", [True, False], ids=["noticed", "not-yet-noticed"])
@pytest.mark.parametrize("mode", [api.ReplicaMode.ACTIVE, api.ReplicaMode.BACKUP])
def test_a_lost_copy_goes_back_where_it_was(shelves, mode, noticed):
    before = shelves.copy(mode)
    shelves.lose(before)
    if noticed:
        report = shelves.manager.verify_replica(before.replica_id)
        assert report.state is STATE.MISSING

    after = shelves.restore()

    assert (after.replica_id, after.location, after.mode) == (
        before.replica_id,
        before.location,
        mode,
    )
    assert after.state is STATE.VERIFIED
    assert shelves.path(after).read_bytes() == BYTES
    assert len(shelves.spares()) == 1


def test_a_damaged_copy_is_never_replaced(shelves):
    copy = shelves.copy()
    path = shelves.path(copy)
    os.chmod(path, 0o600)
    path.write_bytes(b"THE ONLY WORDS")

    with pytest.raises(api.StorageError):
        shelves.restore()

    assert path.read_bytes() == b"THE ONLY WORDS"
    assert shelves.manager.verify_replica(copy.replica_id).state is STATE.CORRUPT


def test_a_copy_recorded_as_missing_which_came_back_is_left_alone(shelves):
    copy = shelves.copy()
    path = shelves.path(copy)
    aside = path.with_name("aside")
    path.rename(aside)
    shelves.manager.verify_replica(copy.replica_id)
    aside.rename(path)
    written = path.stat().st_mtime_ns

    with pytest.raises(api.StorageError):
        shelves.restore()
    assert path.stat().st_mtime_ns == written


def test_nothing_is_restored_without_a_good_copy(shelves):
    copy = shelves.copy()
    shelves.lose(copy)
    [main] = shelves.manager.iter_replica_records(
        digital_asset_id=shelves.asset, store_ref=shelves.main.store_ref
    )
    shelves.lose(main)
    shelves.manager.verify_replica(main.replica_id)

    with pytest.raises(api.StorageError):
        shelves.restore()
    assert [replica.state for replica in shelves.spares()] == [STATE.MISSING]


def test_importing_a_lost_file_again_puts_it_back(shelves):
    [before] = shelves.manager.iter_replica_records(digital_asset_id=shelves.asset)
    shelves.lose(before)
    shelves.manager.verify_replica(before.replica_id)

    result = shelves.manager.ingest_bytes(BYTES)

    assert not result.asset_created and not result.replica_created
    assert result.replica_record.replica_id == before.replica_id
    assert result.verified and shelves.path(before).read_bytes() == BYTES


def test_repair_puts_back_a_lost_copy(shelves):
    plan = shelves.manager.plan_backup(shelves.asset)
    assert plan.destination_store_refs == (shelves.spare.store_ref,)
    copy = shelves.copy(api.ReplicaMode.BACKUP)
    assert shelves.manager.plan_backup(shelves.asset).destination_store_refs == ()
    shelves.lose(copy)
    shelves.manager.verify_replica(copy.replica_id)

    plan = shelves.manager.plan_backup(shelves.asset)
    assert plan.destination_store_refs == (shelves.spare.store_ref,)
    again = shelves.copy(api.ReplicaMode.BACKUP)
    assert again.replica_id == copy.replica_id and again.state is STATE.VERIFIED


def test_repair_leaves_an_empty_store_alone_but_restoring_does_not(shelves):
    """An empty folder may be where a disk should be mounted."""
    copy = shelves.copy(api.ReplicaMode.BACKUP)
    for path in list(shelves.spare.root_path.rglob("*")):
        if path.is_file():
            os.chmod(path, 0o600)
            path.unlink()
    shelves.manager.verify_replica(copy.replica_id)

    assert shelves.manager.plan_backup(shelves.asset).destination_store_refs == ()
    assert shelves.restore().state is STATE.VERIFIED


def test_recovery_finishes_putting_a_file_back(shelves, monkeypatch):
    """Core may die after the bytes are written and before the record says so."""
    [before] = shelves.manager.iter_replica_records(digital_asset_id=shelves.asset)
    shelves.lose(before)
    shelves.manager.verify_replica(before.replica_id)
    operation = uuid4()

    class Died(BaseException):
        pass

    def die(*_, **__):
        raise Died

    with monkeypatch.context() as patch:
        patch.setattr(shelves.manager, "_update_replica_observation", die)
        with pytest.raises(Died):
            shelves.manager.ingest_bytes(BYTES, operation_id=operation)
    assert shelves.path(before).read_bytes() == BYTES

    assert shelves.manager.recover_pending_ingests(operation) == ()
    [after] = shelves.manager.iter_replica_records(digital_asset_id=shelves.asset)
    assert after.replica_id == before.replica_id and after.state is STATE.VERIFIED
