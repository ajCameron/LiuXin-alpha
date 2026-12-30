"""
Check that Core looks for storage records of an older version once, and its jobs don't.

Looking reads every record in the library, and each job used to do it again while Core's
other clients waited.

Example:
    python -m pytest -q tests/core/test_storage_prepared_once.py
"""

from __future__ import annotations

import contextlib
import json
import sqlite3
from pathlib import Path
from shutil import copyfile
from typing import Any

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.ownership import owned_worker_library
from LiuXin_alpha.storage.storage_manager.database_repository import (
    DatabaseStorageMetadataRepository,
)
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def _options(path: Path, *, storage: bool = True) -> dict[str, Any]:
    """Open a small catalogue, with or without its Stores."""
    return {
        "database_path": str(path),
        "db_type": "SQLite",
        "enable_storage_manager": storage,
        "enable_maintenance": False,
        "repair_bootstrap_rows": False,
    }


@pytest.fixture
def catalogue(metadata_template: Path, tmp_path: Path) -> Path:
    """Copy an empty catalogue."""
    path = tmp_path / "library.sqlite"
    copyfile(metadata_template, path)
    return path


@pytest.fixture
def searches(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """List every search for old records."""
    seen: list[Any] = []
    migrate = DatabaseStorageMetadataRepository.migrate_envelopes

    def note(repository: DatabaseStorageMetadataRepository) -> int:
        seen.append(repository.db)
        return migrate(repository)

    monkeypatch.setattr(DatabaseStorageMetadataRepository, "migrate_envelopes", note)
    return seen


def test_jobs_leave_the_search_to_core(catalogue: Path, searches: list[Any]) -> None:
    with create_core(**_options(catalogue), start_jobs=False) as runtime:
        assert searches == [runtime.library.db]
        for _ in range(2):
            with owned_worker_library(
                runtime._catalogue_owner, **_options(catalogue)
            ) as job:
                storage = job.library.storage
                assert storage.metadata_is_durable
                assert storage.db is job.database
        assert searches == [runtime.library.db]
    with create_core(**_options(catalogue), start_jobs=False):
        assert len(searches) == 2, "a Core that opens the library later looks again"


def test_a_job_looks_itself_when_core_has_no_stores(
    catalogue: Path, searches: list[Any]
) -> None:
    """Core never prepared the catalogue here, so nobody can vouch for its records."""
    with create_core(
        **_options(catalogue, storage=False), start_jobs=False
    ) as runtime:
        assert not searches
        with owned_worker_library(
            runtime._catalogue_owner, **_options(catalogue)
        ) as job:
            assert searches == [job.database]


def test_a_job_reads_an_old_record_which_core_rewrote(
    catalogue: Path, tmp_path: Path
) -> None:
    """Store a file, put its record back into the old form, and open the library again."""
    options = _options(catalogue)
    root = tmp_path / "books"
    root.mkdir()
    with create_core(**options, start_jobs=False) as runtime:
        storage = runtime.library.storage
        storage.add_store("Books", "filesystem", root)
        asset = storage.ingest_bytes(b"Emma").asset_record
    with contextlib.closing(sqlite3.connect(catalogue)) as connection, connection:
        [(row_id, text)] = connection.execute(
            "SELECT digital_asset_id, digital_asset_scratch FROM digital_assets"
        )
        old = json.loads(text) | {"version": 0}
        connection.execute(
            "UPDATE digital_assets SET digital_asset_scratch = ?"
            " WHERE digital_asset_id = ?",
            (json.dumps(old, sort_keys=True), row_id),
        )
    connection.close()
    with create_core(**options, start_jobs=False) as runtime:
        assert runtime.library.storage.storage_migration_report.envelope_rows_upgraded
        with owned_worker_library(runtime._catalogue_owner, **options) as job:
            storage = job.library.storage
            assert storage.get_digital_asset_record(asset.digital_asset_id) == asset
