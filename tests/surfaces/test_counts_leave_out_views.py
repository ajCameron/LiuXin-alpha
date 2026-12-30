"""
Check that nothing counts the rows of every view just to show a list of tables.

``duplicate_candidates`` compares every book with every other. The terminal's ``summary``,
``database.summary`` and the web home pages counted it with the tables, which took minutes in a
library of 10,000 books. Core let nobody else in meanwhile.

Example:
    python -m pytest -q tests/surfaces/test_counts_leave_out_views.py
"""

from __future__ import annotations

import io
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.driver_wrapper import DriverWrapper
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.tkinter_gui.backend import TkGuiBackend
from LiuXin_alpha.surfaces.web_readonly.app import ReadOnlyWebApplication
from LiuXin_alpha.surfaces.web_readwrite.app import ReadWriteWebApplication
from tests.surfaces.test_web_readonly import _call_app


@pytest.fixture
def counted(
    driver_spec: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Database, list[str]]]:
    """Open an empty library, and note the name of everything which is counted."""
    names: list[str] = []

    def noting(count: Callable[..., int]) -> Callable[..., int]:
        def counting(self: Any, table: str) -> int:
            names.append(str(table))
            return count(self, table)

        return counting

    monkeypatch.setattr(
        DriverWrapper, "get_record_count", noting(DriverWrapper.get_record_count)
    )
    with Database(
        metadata={"database_path": str(tmp_path / "library.sqlite")},
        db_type=driver_spec.db_type,
        create=True,
        backup=False,
        storage_startup_on_add=False,
    ) as database:
        assert database.driver_wrapper.is_view("duplicate_candidates")
        yield database, names


def _summary(database: Database) -> str:
    output = io.StringIO()
    assert TextDatabaseBrowser(database, output=output).execute_line("summary 300")
    return output.getvalue()


def _page(application: Any) -> Callable[[Database], str]:
    def show(database: Database) -> str:
        status, _headers, body = _call_app(application(database), "/")
        assert status == "200 OK"
        return body.decode()

    return show


def _window(database: Database) -> str:
    summaries = TkGuiBackend(database).table_summaries(include_counts=True)
    counts = {table.name: table.record_count for table in summaries}
    assert counts["duplicate_candidates"] is None
    assert counts["works"] is not None
    return " ".join(counts)


@pytest.mark.parametrize(
    "show",
    [
        _summary,
        _page(ReadOnlyWebApplication),
        _page(ReadWriteWebApplication),
        _window,
    ],
    ids=["terminal", "web, read-only", "web, read-write", "window"],
)
def test_lists_of_tables_do_not_count_views(
    counted: tuple[Database, list[str]], show: Callable[[Database], str]
) -> None:
    """Every table is still counted."""
    database, names = counted
    shown = show(database)
    views = set(database.driver_wrapper.get_views())
    assert not views & set(names)
    assert "works" in names and "works" in shown


def test_core_names_views_without_counting_them(
    driver_spec: Any, tmp_path: Path
) -> None:
    """They keep their place among the categories."""
    with create_core(
        database_path=str(tmp_path / "library.sqlite"),
        db_type=driver_spec.db_type,
        create=True,
    ) as core:
        summary = core.query("database.summary")
        views = set(core.database.driver_wrapper.get_views())

    assert "duplicate_candidates" in views == set(summary["views"])
    assert not views & set(summary["counts"])
    assert summary["table_count"] == len(summary["counts"])
    assert None not in summary["counts"].values()
    grouped = {name for names in summary["categories"].values() for name in names}
    assert views < grouped
