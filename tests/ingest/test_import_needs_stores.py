"""
A job which opens the library for itself, and can't read its list of Stores, says so.

Example:
    python -m pytest -q tests/ingest/test_import_needs_stores.py
"""

from __future__ import annotations

from typing import Any

import pytest

from LiuXin_alpha.core.ownership import owned_worker_library
from LiuXin_alpha.storage.api import StorageManagementError
from LiuXin_alpha.storage.storage_manager.store_bootstrap import StoreBootstrapper
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.ingest.test_import_covers import opened as opened


def test_a_job_which_cannot_read_the_stores_gives_the_reason(
    opened: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """It went on with no Stores, and failed with only the missing Store's UUID."""

    load = StoreBootstrapper.load

    def locked(self: Any, *args: Any, **options: Any) -> Any:
        if options.get("configuration_only"):  # Core refreshing its own list.
            return load(self, *args, **options)
        raise OSError("database is locked")

    with opened() as library:
        shelf = library.store("Shelf", writable=False)
        owner = library.core._catalogue_owner
        connection = library.core.services.database_connection
        with monkeypatch.context() as broken:
            broken.setattr(StoreBootstrapper, "load", locked)
            with pytest.raises(StorageManagementError, match="database is locked"):
                with owned_worker_library(owner, **connection, create=False):
                    pytest.fail("It went on without Stores")
        # A plan asks Core, whose Stores are open already.
        assert library.job("ingest.metadata.plan", store_id=shelf)["report_path"]
