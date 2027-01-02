"""
Read one Store's files without reading the rest of the library, and get the same answer.

Opening a library, and each question about one Store, used to decode every file record.
These checks count the rows read, and compare with the answer from whole records.

Example:
    python -m pytest -q tests/storage/workflows/test_reading_one_store.py
"""

from __future__ import annotations

import dataclasses

import pytest

from LiuXin_alpha.ingest.embedded_metadata.store_files import file_rows, page_of_files
from LiuXin_alpha.storage import api
from LiuXin_alpha.storage.api.storage_manager_api import READABLE_REPLICA_STATES
from LiuXin_alpha.storage.api.storage_manager_api.replicas_api import (
    ReplicaLifecycleAPI,
)
from LiuXin_alpha.storage.durable_manager import StorageManager
from LiuXin_alpha.storage.storage_manager.database_repository import (
    DatabaseStorageMetadataRepository,
)
from LiuXin_alpha.storage.stores import FilesystemStore


@pytest.fixture
def shelves(db, tmp_path):
    """Two Stores: three books in the main one, and one of them copied to the spare."""
    stores = []
    for name in ("main", "spare"):
        (tmp_path / name).mkdir()
        stores.append(FilesystemStore(tmp_path / name))
    main, spare = stores
    manager = StorageManager(db=db, stores=stores, default_store_ref=main.store_ref)
    assets = [
        manager.ingest_bytes(text).asset_record.digital_asset_id
        for text in (b"one", b"twelve", b"three")
    ]
    manager.replicate_digital_asset(assets[1], destination_store_ref=spare.store_ref)
    return manager, main.store_ref, spare.store_ref, assets


def _whole_records(manager, store_ref):
    """List a Store's files the general way, from complete records."""
    return [
        (asset, key) for asset, key, _ in ReplicaLifecycleAPI.iter_store_files(manager, store_ref)
    ]


@pytest.fixture
def decoded(monkeypatch):
    """Count the records decoded."""
    seen = []
    decode = DatabaseStorageMetadataRepository._load_optional_record

    def counting(self, row, column):
        seen.append(column)
        return decode(self, row, column)

    monkeypatch.setattr(
        DatabaseStorageMetadataRepository, "_load_optional_record", counting
    )
    return seen


def test_opening_a_library_decodes_no_records(db, shelves, decoded):
    manager = StorageManager(db=db)
    assert manager.storage_migration_report.envelope_rows_upgraded == 0
    assert decoded == []


def test_a_stores_files_are_listed_without_decoding_them(db, shelves, decoded):
    manager, main, spare, assets = shelves
    files = list(manager.iter_store_files(main))
    copies = list(manager.iter_store_files(spare))
    rows = file_rows(page_of_files(db, manager, main)[0])
    assert decoded == []
    assert [(asset, size) for asset, _, size in files] == list(
        zip(assets, (3, 6, 5), strict=True)
    )
    assert [asset for asset, _, _ in copies] == [assets[1]]
    assert [file[:2] for file in files] == _whole_records(manager, main)
    assert [(row["file_id"], row["file_size_bytes"]) for row in rows] == [
        (asset, size) for asset, _, size in files
    ]


def test_a_store_filter_decodes_only_that_stores_records(shelves, decoded):
    manager, main, spare, assets = shelves
    [copy] = manager.iter_replica_records(store_ref=spare)
    assert copy.digital_asset_id == assets[1]
    assert len(decoded) == 1
    assert len(list(manager.iter_replica_records(store_ref=main))) == 3
    assert not list(manager.iter_replica_records(store_ref=spare, mode=api.ReplicaMode.CACHE))


@pytest.mark.parametrize("state", list(api.ReplicaState))
def test_only_readable_files_are_listed(shelves, state):
    manager, main, _, _ = shelves
    first = next(iter(manager.iter_replica_records(store_ref=main)))
    manager._replicas[first.replica_id] = dataclasses.replace(
        first, observation=dataclasses.replace(first.observation, state=state)
    )
    files = [file[:2] for file in manager.iter_store_files(main)]
    assert files == _whole_records(manager, main)
    assert len(files) == (3 if state in READABLE_REPLICA_STATES else 2)


@pytest.mark.parametrize("name", ["odd\udcff.epub", "back\\slash.epub", "Émile.epub"])
def test_a_key_the_database_escapes_comes_back_whole(db, shelves, name):
    manager, main, _, assets = shelves
    first = next(iter(manager.iter_replica_records(store_ref=main)))
    manager._replicas[first.replica_id] = dataclasses.replace(
        first, location=dataclasses.replace(first.location, key=name)
    )
    assert next(iter(manager.iter_store_files(main)))[:2] == (assets[0], name)
    assert file_rows(page_of_files(db, manager, main)[0])[0]["file_storage_key"] == name
