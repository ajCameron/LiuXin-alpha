"""Exercise the real durable workers while the live library keeps serving reads."""

import contextlib
import io
import sqlite3
import time

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.databases.search_functions import register_search_functions
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.folder_activity import FolderActivity
from tests.support.embedded_metadata_books import epub_bytes


def test_background_copy_and_metadata_keep_live_library_usable(tmp_path):
    source = tmp_path / "source"
    source.mkdir()
    for number in range(3):
        folder = source / str(number)
        folder.mkdir()
        (folder / "book.epub").write_bytes(
            epub_bytes(f"Background {number}", ["Reader"])
        )
    with create_core(
        database_path=tmp_path / "catalog.sqlite",
        db_type="SQLite",
        create=True,
        cache_type="schema_backed",
        enable_storage_manager=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as core:
        shell = TextDatabaseBrowser(core, output=io.StringIO())
        task = FolderActivity(
            shell,
            source,
            {"copy_root": str(tmp_path / "managed"), "copy_name": "Managed"},
            "stream",
        )
        deadline = time.monotonic() + 120
        reads = 0
        edited_title = None
        read_during_job = False
        while task.active and time.monotonic() < deadline:
            task.poll()
            result = shell.execute_core_query(
                "browse.works", payload={"offset": 0, "limit": 10}
            )
            assert "records" in result
            if result["records"] and task.active and edited_title is None:
                row = result["records"][0]
                edited_title = row["title"]
                shell.execute_line(
                    f"set works {row['work_id']} work_title Edited-during-import"
                )
            reads += 1
            read_during_job |= bool(task.job_id and task.receipt)
            time.sleep(0.02)
        assert not task.active, task.lines()
        assert task.stage == "Finished", task.lines()
        assert task.books_created == 3, task.lines()
        assert reads > 3 and read_during_job
        result = shell.execute_core_query(
            "browse.works", payload={"offset": 0, "limit": 10}
        )
        assert edited_title is not None
        expected = {f"Background {n}" for n in range(3)} - {edited_title}
        assert {row["title"] for row in result["records"]} == expected | {
            "Edited-during-import"
        }
        assert len(list(source.rglob("*.epub"))) == 3
        assert task.scan["copied_assets"] == 3


@pytest.mark.parametrize("closing", [False, True])
def test_cancel_or_close_while_real_copy_worker_runs(tmp_path, closing):
    source = tmp_path / "source"
    source.mkdir()
    for number in range(8):
        (source / f"{number}.epub").write_bytes(bytes([number]) * (8 * 1024 * 1024))
    with create_core(
        database_path=tmp_path / "catalog.sqlite",
        db_type="SQLite",
        create=True,
        enable_storage_manager=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as core:
        shell = TextDatabaseBrowser(core, output=io.StringIO())
        task = FolderActivity(
            shell,
            source,
            {"copy_root": str(tmp_path / "managed"), "copy_name": "Managed"},
            "stream",
        )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            task.poll()
            if task.job_id:
                job = shell.execute_core_query(
                    "jobs.get", payload={"job_id": task.job_id}
                )["job"]
                if job["state"] == "running":
                    break
            time.sleep(0.01)
        else:
            pytest.fail(f"Worker never observed running: {task.lines()}")
        if closing:
            task.close()
            core.shutdown()
        else:
            task.cancel()
        while time.monotonic() < deadline:
            task.poll()
            if closing:
                with (
                    contextlib.closing(sqlite3.connect(tmp_path / "catalog.sqlite.jobs.sqlite")) as ledger,
                    ledger,
                ):
                    state = ledger.execute(
                        "SELECT state FROM job_runs ORDER BY job_run_id DESC LIMIT 1"
                    ).fetchone()[0]
                job = {
                    "state": state,
                    "execution": {}
                    if state not in ("queued", "leased", "running")
                    else None,
                }
            else:
                job = shell.execute_core_query(
                    "jobs.get", payload={"job_id": task.job_id}
                )["job"]
            if job.get("execution") is not None and (closing or not task.active):
                break
            time.sleep(0.02)
        else:
            pytest.fail(f"Cancellation did not settle: {task.lines()}")
        assert job["state"] == "cancelled", job
        assert task.batch == 0  # No metadata phase may be scheduled after cancellation.
        assert len(list(source.glob("*.epub"))) == 8
        with (
            contextlib.closing(sqlite3.connect(tmp_path / "catalog.sqlite")) as database,
            database,
        ):
            register_search_functions(database)
            assert database.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            assert database.execute("SELECT COUNT(*) FROM works").fetchone()[0] == 0
