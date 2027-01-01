"""Register and download a website into a library on PostgreSQL."""

from __future__ import annotations

import os
import time
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.factory import create_core
from tests.ingest.test_web_acquisition import site as site
from tests.support.core_crash import disposable_database

SERVER = os.environ.get("LIUXIN_TEST_POSTGRES_URL", "")
pytestmark = pytest.mark.skipif(not SERVER, reason="needs LIUXIN_TEST_POSTGRES_URL")


def _finished(core: Any, number: int) -> dict[str, Any]:
    """Wait for the last of so many jobs, and return its result."""
    limit = time.monotonic() + 90
    while time.monotonic() < limit:
        jobs = core.query("jobs.list", {})["jobs"]
        done = [job for job in jobs if job["state"] in {"succeeded", "failed"}]
        if len(done) == number:
            last = max(done, key=lambda job: job["submitted_at"])
            found = core.query("jobs.result", {"job_id": last["job_id"]})
            assert found["execution"]["ok"], found
            return dict(found["execution"]["result"])
        time.sleep(0.2)
    raise AssertionError("The job has not finished")


def test_a_website_is_registered_then_downloaded(
    site: dict[str, Any], tmp_path: Path
) -> None:
    with (
        disposable_database(SERVER) as (_name, url),
        create_core(
            db_type="PostgreSQL",
            database_metadata={"postgres_url": url, "schema": "library"},
            create=True,
            durable_job_path=str(tmp_path / "jobs.sqlite"),
            enable_maintenance=False,
        ) as core,
    ):
        store = core.library.storage.add_filesystem_store("Kept", tmp_path / "kept")
        options = {
            "root_url": site["root"],
            "requests_per_hour": 0,
            "state_directory": str(tmp_path / "staging"),
            "min_free_bytes": 0,
        }
        core.command("ingest.web.start", {"options": options})
        assert _finished(core, 1)["registered_files"] == 2
        keep = {
            "mode": "download",
            "registered_only": True,
            "destination": str(store.store_uuid),
        }
        core.command("ingest.web.start", {"options": {**options, **keep}})
        report = _finished(core, 2)
        assert report["status"] == "complete", report["errors"]
        assert report["downloaded_files"] == 2 and report["assets_created"] == 1
        # A later run finds what is there already.
        core.command("ingest.web.start", {"options": {**options, **keep}})
        assert _finished(core, 3)["assets_created"] == 0
