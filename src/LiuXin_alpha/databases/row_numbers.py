"""
Keep SQLite from giving a deleted row's number to a new row.

SQLite numbers a new row one above the highest it can find. So once the newest row has been
deleted, the next one gets its number, and an edit still on its way to the deleted book lands
on the new one. ``AUTOINCREMENT`` makes a table remember the highest number it ever gave out.
PostgreSQL's identity columns never reuse one.

``AUTOINCREMENT`` changes a table's definition and nothing about how its rows are stored. An
existing library is therefore changed by editing the stored definitions, which takes the same
moment at any size. Copying its tables would mean rewriting the whole library.
"""

from __future__ import annotations

import re
import sqlite3
from contextlib import closing
from typing import Any

from LiuXin_alpha_plugins.api.database.errors import DatabaseIntegrityError

from LiuXin_alpha.databases import change_log
from LiuXin_alpha.databases.search_functions import register_search_functions

# A row with a fixed number, as "INTEGER PRIMARY KEY CHECK (id = 1)" has, needs no memory.
_REUSES = re.compile(
    r"\bINTEGER\s+PRIMARY\s+KEY\b(?!\s*(?:AUTOINCREMENT|ASC|DESC|CHECK|ON)\b)",
    re.IGNORECASE,
)


def _rows(connection: Any, sql: str, parameters: tuple[Any, ...] = ()) -> list[Any]:
    with closing(connection.execute(sql, parameters)) as cursor:
        return list(cursor.fetchall())


def _quoted(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _columns(connection: Any, table: str) -> list[tuple[Any, ...]]:
    return [
        tuple(row) for row in _rows(connection, f"PRAGMA table_xinfo({_quoted(table)})")
    ]


def tables_reusing_numbers(connection: Any) -> dict[str, str]:
    """
    Find the tables which would give a deleted row's number to a new row.

    Example:
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> tables_reusing_numbers(c)
        {'tags': 'CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)'}


    :param connection: An open SQLite connection.
    :return: Each such table's name and definition.
    """
    definitions = {
        name: sql
        for name, sql in _rows(
            connection, "SELECT name, sql FROM sqlite_master WHERE type='table'"
        )
        if sql and _REUSES.search(sql)
    }
    if not definitions:
        return {}
    # A virtual table's own tables look ordinary, and belong to its module.
    ordinary = {
        row[1]
        for row in _rows(connection, "PRAGMA main.table_list")
        if row[2] == "table"
    }
    return {name: sql for name, sql in definitions.items() if name in ordinary}


def _remembering(connection: Any, tables: dict[str, str]) -> dict[str, str]:
    """Write each new definition, and try it out on an empty database first."""
    changed = {
        name: _REUSES.sub(lambda found: found[0] + " AUTOINCREMENT", sql)
        for name, sql in tables.items()
    }
    with closing(sqlite3.connect(":memory:")) as trial:
        register_search_functions(trial)
        for name, sql in changed.items():
            trial.execute(sql)
            if _columns(trial, name) != _columns(connection, name):
                raise DatabaseIntegrityError(
                    f"Table {name!r} would change more than its numbering"
                )
    return changed


def _highest_numbers(connection: Any, tables: dict[str, str]) -> dict[str, int]:
    """Find the highest number each table has given out, as far as the library knows."""
    highest = {}
    for name in tables:
        [[number]] = _rows(connection, f"SELECT max(rowid) FROM {_quoted(name)}")
        highest[name] = max(number or 0, 0)
    if _rows(
        connection,
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
        (change_log.LOG_TABLE,),
    ):
        for name, number in _rows(
            connection,
            f"SELECT {change_log.CHANGE_TABLE}, max({change_log.CHANGE_ROW_ID}) "
            f"FROM {change_log.LOG_TABLE} GROUP BY 1",
        ):
            if name in highest and number is not None:
                highest[name] = max(highest[name], number)
    return highest


def stop_reusing_numbers(connection: Any) -> tuple[str, ...]:
    """
    Have every table remember the highest number it gave out, within the caller's transaction.

    Numbers which the change log shows were deleted before stay out of use too. The new
    definitions are tried on an empty database, and checked again in place, before the caller
    commits; on an error the caller must roll back.

    Example:
        >>> c = sqlite3.connect(":memory:", isolation_level=None)
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY, tag TEXT)")
        >>> _ = c.execute("INSERT INTO tags (tag) VALUES ('Gothic')")
        >>> _ = c.execute("BEGIN IMMEDIATE")
        >>> stop_reusing_numbers(c)
        ('tags',)
        >>> _ = c.execute("COMMIT")
        >>> _ = c.execute("DELETE FROM tags")
        >>> c.execute("INSERT INTO tags (tag) VALUES ('Horror')").lastrowid
        2


    :param connection: A SQLite connection whose transaction the caller owns.
    :return: The tables which were changed.
    :raises DatabaseIntegrityError: A definition would change more than the numbering.
    """
    tables = tables_reusing_numbers(connection)
    if not tables:
        return ()
    changed = _remembering(connection, tables)
    highest = _highest_numbers(connection, tables)
    columns = {name: _columns(connection, name) for name in tables}
    if not _rows(
        connection, "SELECT 1 FROM sqlite_master WHERE name='sqlite_sequence'"
    ):
        # SQLite makes its own table of highest numbers with the first table needing it.
        connection.execute(
            "CREATE TABLE liuxin_numbering (id INTEGER PRIMARY KEY AUTOINCREMENT)"
        ).close()
        connection.execute("DROP TABLE liuxin_numbering").close()
    [[version]] = _rows(connection, "PRAGMA schema_version")
    connection.execute("PRAGMA writable_schema=ON").close()
    try:
        for name, sql in changed.items():
            connection.execute(
                "UPDATE sqlite_master SET sql=? WHERE type='table' AND name=?",
                (sql, name),
            ).close()
        # Other connections read the definitions again when this number changes.
        connection.execute(f"PRAGMA schema_version={int(version) + 1}").close()
    finally:
        connection.execute("PRAGMA writable_schema=RESET").close()
    for name, number in highest.items():
        connection.execute("DELETE FROM sqlite_sequence WHERE name=?", (name,)).close()
        connection.execute(
            "INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)", (name, number)
        ).close()
    if tables_reusing_numbers(connection) or any(
        _columns(connection, name) != before for name, before in columns.items()
    ):
        raise DatabaseIntegrityError("The library's new numbering did not take effect")
    return tuple(tables)
