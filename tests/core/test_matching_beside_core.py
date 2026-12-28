"""
Check that a job's matching and Core's own commands never wait for each other in a circle.

A plan job matches through its own library, whose transactions queue for Core's lock. Core
commands match too, already holding that lock. Both share one index of the catalogue's
titles, so the order in which they take the two locks matters.

Example:
    python -m pytest -q tests/core/test_matching_beside_core.py
"""

from __future__ import annotations

import threading
import time
from pathlib import Path
from shutil import copyfile
from typing import Any

import pytest

from LiuXin_alpha.catalog.api.common import MetadataCandidate
from LiuXin_alpha.catalog.matching import row_index
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.ownership import owned_worker_library
from tests.core.test_native_metadata_completion import result
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def _options(path: Path) -> dict[str, Any]:
    """Open a small catalogue without the services that this test doesn't use."""
    return {
        "database_path": str(path),
        "db_type": "SQLite",
        "enable_storage_manager": False,
        "enable_maintenance": False,
        "repair_bootstrap_rows": False,
        "cache_type": "schema_backed",
    }


def _title_index(catalog: Any) -> row_index.RowIndex:
    """Find the title index which every library on this catalogue shares."""
    return row_index.index_for(
        catalog.works, "work-titles", texts=lambda row: [row.get("work_title")]
    )


def _match(catalog: Any, title: str) -> Any:
    """Match one title, as planning a book does."""
    return catalog.works.match(MetadataCandidate({"title": title}))


@pytest.mark.parametrize("built", [False, True], ids=["first match", "later match"])
def test_a_waiting_job_never_holds_the_index(
    metadata_template: Path, tmp_path: Path, built: bool
) -> None:
    """
    Match in a job while Core's lock is held, and check that Core can still use the index.

    Example:
        python -m pytest -q tests/core/test_matching_beside_core.py -k holds
    """
    path = tmp_path / "library.sqlite"
    copyfile(metadata_template, path)
    with create_core(**_options(path), start_jobs=False) as runtime:
        result(runtime, "metadata.create", data={"title": "Emma"})
        with owned_worker_library(runtime._catalogue_owner, **_options(path)) as job:
            catalog = job.core_services.catalog
            if built:
                assert _match(catalog, "Emma").entity_id is not None
            index = _title_index(catalog)
            result(runtime, "metadata.create", data={"title": "Persuasion"})
            found: list[Any] = []
            worker = threading.Thread(
                target=lambda: found.append(_match(catalog, "Persuasion")), daemon=True
            )
            with runtime._command_lock:
                worker.start()
                time.sleep(0.5)  # Long enough to reach whichever lock it waits for.
                assert index.lock.acquire(timeout=5), "the job holds the index"
                index.lock.release()
            worker.join(30)
            assert found and found[0].entity_id is not None
