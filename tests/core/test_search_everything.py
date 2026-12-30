"""
Search every table which people write in, without naming any.

``search.global`` used to fail in every library unless it was told which tables to search, and
in every table of more than 10,000 rows.

Example:
    python -m pytest -q tests/core/test_search_everything.py
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.program_services import browse_pages, catalog
from tests.support.catalogue_questions import fill


@pytest.fixture(scope="module", params=[None, "schema_backed"])
def core(request: Any, tmp_path_factory: pytest.TempPathFactory) -> Iterator[Any]:
    """Open a library with a few of everything."""
    folder: Path = tmp_path_factory.mktemp("search")
    with create_core(
        database_path=str(folder / "library.sqlite"),
        db_type="SQLite",
        create=True,
        durable_job_path=str(folder / "jobs"),
        enable_maintenance=False,
        cache_type=request.param,
    ) as runtime:
        fill(runtime)
        yield runtime


def _found(core: Any, text: str, **options: Any) -> dict[str, Any]:
    result = core.query("search.global", {"text": text, **options})
    assert isinstance(result, dict)
    return result


def test_books_people_and_tags_are_found_together(core: Any) -> None:
    """Each match says which table it is from, books first."""
    found = _found(core, "EMMA")
    assert [item["table"] for item in found["items"]] == [
        "works",
        "works",
        "agents",
        "tags",
        "tags",
    ]
    assert found["items"][2]["row"]["agent_canonical_name"] == "Emma Tennant"
    assert found["total"] == 5
    assert not found["has_more"]


@pytest.mark.parametrize(
    ("text", "table"),
    [
        ("9780141439587", "entity_identifiers"),
        ("read twice", "notes"),
        ("regency", "genres"),
        ("regency", "subjects"),
        ("regency", "series"),
    ],
)
def test_other_things_people_write_are_found(core: Any, text: str, table: str) -> None:
    """Identifiers, notes and trees are searched as well."""
    assert table in {item["table"] for item in _found(core, text)["items"]}


def test_what_liuxin_keeps_for_itself_is_left_out(core: Any) -> None:
    """The change log names a table on nearly every row, for one."""
    core.command("preferences.set", {"key": "secret_garden", "value": "hidden"})
    assert _found(core, "secret_garden")["total"] == 0
    named = _found(core, "secret_garden", tables=["preferences"])
    assert named["total"] == 1


def test_every_searched_table_exists_and_has_an_id(core: Any) -> None:
    """A table which is renamed must not drop out of the search without a word."""
    assert _found(core, "emma")["tables"] == list(catalog.SEARCHED_TABLES)
    for table in catalog.SEARCHED_TABLES:
        page = browse_pages.find_text(core, table, "emma", limit=1, offset=0)
        assert page is not None, table


@pytest.mark.parametrize("size", [1, 2, 3])
def test_pages_run_on_from_table_to_table(core: Any, size: int) -> None:
    """Put together, the pages are the whole result."""
    whole = _found(core, "emma")
    pages: list[Any] = []
    for offset in range(0, 5, size):
        page = _found(core, "emma", limit=size, offset=offset)
        assert page["total"] == 5
        assert page["has_more"] is (offset + size < 5)
        pages += page["items"]
    assert pages == whole["items"]
    assert _found(core, "emma", limit=0)["items"] == []
    assert _found(core, "emma", limit=0)["total"] == 5
    assert _found(core, "emma", offset=50)["items"] == []


def test_a_view_may_still_be_named(core: Any) -> None:
    """It is read whole, so the old limit holds for it."""
    found = _found(core, "emma", tables=["agent_credits_v", "works"], limit=1, offset=1)
    assert found["total"] == 3
    assert [item["table"] for item in found["items"]] == ["works"]


def test_a_table_may_have_any_size(core: Any, monkeypatch: Any) -> None:
    """Rows are looked at one by one, so the limit on whole tables doesn't apply."""
    monkeypatch.setattr(catalog, "SCAN_ROWS", 1)
    assert _found(core, "emma")["total"] == 5
