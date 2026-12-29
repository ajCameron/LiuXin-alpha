"""Import books with covers into PostgreSQL, whose catalogues can't record covers yet."""

import os
from pathlib import Path

import pytest

from LiuXin_alpha.core.factory import create_core
from tests.ingest.test_import_covers import EMMA, Library
from tests.support.core_crash import disposable_database
from tests.support.embedded_metadata_books import epub_bytes

URL = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="needs LIUXIN_TEST_POSTGRES_URL")


def test_a_book_is_added_without_the_cover_that_its_catalogue_cannot_record(tmp_path):
    with (
        disposable_database(URL) as (_, private),
        create_core(
            database_metadata={"postgres_url": private, "schema": "library"},
            db_type="PostgreSQL",
            create=True,
            enable_maintenance=False,
            durable_job_path=str(tmp_path / "jobs.sqlite"),
        ) as core,
    ):
        library = Library(core, tmp_path)
        shelf = library.store("Shelf", writable=True)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", ["Jane Austen"], cover=EMMA)})
        report = library.add_books(shelf)
        summary = report["summary"]
        assert summary["outcomes"] == {"created": 1}
        assert summary["covers_saved"] == 0
        said = Path(report["report_path"]).read_text(encoding="utf-8")
        assert "can't record covers yet" in said
        assert core.query("metadata.search", {})["total_count"] == 1
        stored = [path for path in (tmp_path / "Shelf").rglob("*") if path.is_file()]
        assert [path.name for path in stored] == ["Emma.epub"], "no stray cover file"
