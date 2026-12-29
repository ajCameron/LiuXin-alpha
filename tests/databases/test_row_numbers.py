"""
Check that a deleted row's number is never given to a new row.

Example:
    python -m pytest -q tests/databases/test_row_numbers.py
"""

from __future__ import annotations

import shutil
import sqlite3
from collections.abc import Callable
from contextlib import AbstractContextManager, closing
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.library_services import LibraryServices
from LiuXin_alpha.databases import row_numbers
from LiuXin_alpha.databases.database_driver_plugins.SQL.databasedriver.sqlite_dump import (
    iter_sqlite_dump,
)
from LiuXin_alpha.databases.row_numbers import (
    stop_reusing_numbers,
    tables_reusing_numbers,
)
from LiuXin_alpha.databases.search_functions import register_search_functions

Open = Callable[..., AbstractContextManager[Any]]


@pytest.fixture(params=["SQLite", "SQLite_apsw"])
def opened(request: Any, tmp_path: Path) -> Open:
    """Open the test's library, or make it."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")

    def open_library(**options: Any) -> AbstractContextManager[Any]:
        return LibraryServices.open(
            database_path=str(tmp_path / "library.sqlite"),
            db_type=request.param,
            enable_maintenance=False,
            **options,
        )

    return open_library


def _connect(path: Path) -> closing[sqlite3.Connection]:
    connection = sqlite3.connect(path, isolation_level=None)
    register_search_functions(connection)
    return closing(connection)


def _make_old(path: Path) -> None:
    """Give a library the definitions it had before its numbers were remembered."""
    with _connect(path) as library:
        [[version]] = library.execute("PRAGMA schema_version")
        library.execute("BEGIN IMMEDIATE")
        library.execute("PRAGMA writable_schema=ON")
        library.execute(
            "UPDATE sqlite_master SET sql=replace(sql, ' AUTOINCREMENT', '') "
            "WHERE type='table' AND name NOT IN ('sqlite_sequence', 'catalog_changes')"
        )
        library.execute(f"PRAGMA schema_version={version + 1}")
        library.execute("PRAGMA writable_schema=RESET")
        library.execute("DELETE FROM sqlite_sequence WHERE name<>'catalog_changes'")
        library.execute("COMMIT")
        assert len(tables_reusing_numbers(library)) > 150


def _contents(path: Path) -> list[str]:
    """Write a library out as SQL, without what this change is meant to alter."""
    with _connect(path) as library:
        assert library.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert library.execute("PRAGMA foreign_key_check").fetchall() == []
        return [
            line.replace(" AUTOINCREMENT", "")
            for line in iter_sqlite_dump(library)
            if '"sqlite_sequence"' not in line
        ]


def test_no_table_of_a_new_library_reuses_a_number(
    opened: Open, tmp_path: Path
) -> None:
    with opened(create=True) as library:
        works = library.core_services.catalog.works
        first = works.create({"title": "Emma"})
        works.delete(first)
        assert works.create({"title": "Persuasion"}) > first
    with _connect(tmp_path / "library.sqlite") as connection:
        assert tables_reusing_numbers(connection) == {}


def test_opening_an_old_library_stops_the_reuse(opened: Open, tmp_path: Path) -> None:
    path = tmp_path / "library.sqlite"
    with opened(create=True) as library:
        works = library.core_services.catalog.works
        kept, deleted = (works.create({"title": title}) for title in ("Emma", "Emmma"))
        works.delete(deleted)
    _make_old(path)
    before = _contents(path)

    with opened():
        pass

    assert _contents(path) == before
    with opened() as library:
        works = library.core_services.catalog.works
        assert works.get(kept) is not None
        # Only the change log still knew that this number had been given out.
        assert works.create({"title": "Persuasion"}) == deleted + 1


@pytest.mark.parametrize(
    ("step", "wrong"),
    [
        # Each call differs, so no table seems to keep its columns.
        ("_columns", lambda *_: [object()]),
        # Not a number, which is found once every definition is changed.
        ("_highest_numbers", lambda *_: {"works": object()}),
    ],
)
def test_a_failed_change_leaves_a_library_which_opens(
    opened: Open,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    step: str,
    wrong: Any,
) -> None:
    path = tmp_path / "library.sqlite"
    with opened(create=True):
        pass
    _make_old(path)
    before = _contents(path)

    with monkeypatch.context() as broken:
        broken.setattr(row_numbers, step, wrong)
        with opened() as library:
            assert library.library.db is not None
    with _connect(path) as connection:
        assert len(tables_reusing_numbers(connection)) > 150
    assert _contents(path) == before

    with opened():  # The next opening tries again.
        pass
    with _connect(path) as connection:
        assert tables_reusing_numbers(connection) == {}


def test_a_restored_dump_remembers_deleted_numbers(
    opened: Open, tmp_path: Path
) -> None:
    with opened(create=True) as library:
        works = library.core_services.catalog.works
        deleted = works.create({"title": "Emma"})
        works.delete(deleted)
    with (
        _connect(tmp_path / "library.sqlite") as library,
        _connect(tmp_path / "copy.sqlite") as copy,
    ):
        copy.executescript("".join(iter_sqlite_dump(library)))
    shutil.move(tmp_path / "copy.sqlite", tmp_path / "library.sqlite")
    with opened() as library:
        works = library.core_services.catalog.works
        assert works.create({"title": "Persuasion"}) == deleted + 1


def test_only_ordinary_tables_with_free_numbers_are_changed() -> None:
    with closing(sqlite3.connect(":memory:", isolation_level=None)) as connection:
        for sql in (
            "CREATE TABLE plain (id INTEGER PRIMARY KEY, words TEXT DEFAULT 'a')",
            "CREATE TABLE fixed (id INTEGER PRIMARY KEY CHECK (id = 1))",
            "CREATE TABLE already (id INTEGER PRIMARY KEY AUTOINCREMENT)",
            "CREATE TABLE named (id TEXT PRIMARY KEY)",
            "CREATE VIRTUAL TABLE words USING fts5(word)",
        ):
            connection.execute(sql)
        connection.execute("INSERT INTO words VALUES ('emma')")
        connection.execute("BEGIN IMMEDIATE")
        assert stop_reusing_numbers(connection) == ("plain",)
        connection.execute("COMMIT")
        assert stop_reusing_numbers(connection) == ()
        assert connection.execute("SELECT * FROM words('emma')").fetchall()
        assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
