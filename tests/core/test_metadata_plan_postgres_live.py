"""Plan metadata imports in small steps into a library on PostgreSQL."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from LiuXin_alpha.catalog.matching import row_index
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.ingest.embedded_metadata import plan_source
from tests.ingest.test_import_covers import Library
from tests.support.core_crash import disposable_database
from tests.support.embedded_metadata_books import epub_bytes

URL = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="needs LIUXIN_TEST_POSTGRES_URL")


def test_core_builds_its_indexes_in_steps_and_keeps_them(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(plan_source, "SLICE_SECONDS", 0)
    monkeypatch.setattr(plan_source, "PAGE", 2)
    monkeypatch.setattr(row_index, "SLICE_ROWS", 500)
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
        titles = ["Emma", "Persuasion", "Sanditon"]
        books = {title: epub_bytes(title, ["Jane Austen"]) for title in titles}
        library.shelve("Shelf", books)
        for title in titles[:2]:
            library.command("metadata.create", data={"title": title})

        def decisions() -> list[str]:
            plan = json.loads(
                Path(
                    library.job("ingest.metadata.plan", store_id=shelf)["report_path"]
                ).read_text(encoding="utf-8")
            )
            return [book["work_check"]["decision"] for book in plan["books"]]

        assert decisions() == ["match", "match", "no_match"]
        # The indexes stay, and follow what is added.
        builds = []
        begin = row_index.RowIndex._take_cursor
        monkeypatch.setattr(
            row_index.RowIndex,
            "_take_cursor",
            lambda index: (builds.append(index), begin(index))[1],
        )
        library.command("metadata.create", data={"title": "Sanditon"})
        assert decisions() == ["match"] * 3
        assert builds == []
