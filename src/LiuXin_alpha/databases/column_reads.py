"""
Read a few columns of many rows, as plain tuples.

A stored file's row carries a record of about 1 KB, which takes far longer to decode than
to read. Work that needs only a name, a size or an ID for each of 100,000 rows asks for
those columns here, and leaves the rest in the database.

Example:
    >>> read_columns(db.macros, "stores", ("store_id", "store_name"))  # doctest: +SKIP
    [(1, 'Originals')]
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from LiuXin_alpha.databases.schema_readers import quote_identifier


def read_columns(
    macros: Any,
    table: str,
    columns: Sequence[str],
    *,
    where: Mapping[str, Any] | None = None,
    joined: tuple[str, str, Sequence[str]] | None = None,
    after: int | None = None,
    limit: int | None = None,
) -> list[tuple[Any, ...]]:
    """
    Read chosen columns of the rows which match, in ID order.

    Example:
        >>> read_columns(db.macros, "stores", ("store_name",), where={"store_id": 1})  # doctest: +SKIP
        [('Originals',)]


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param columns: Its columns to return.
    :param where: Exact values which the rows must hold; None matches SQL NULL.
    :param joined: Another table, the column of ``table`` holding its row's ID, and its
        columns to add to each result. They are None where it has no such row.
    :param after: Only rows with higher IDs than this.
    :param limit: Most rows to read.
    :return: One tuple for each row: ``columns``, then the joined columns.
    """
    table = macros._physical_table(table)
    macros._validate_columns(table, columns)
    condition, values = macros._equality_predicates(table, where)
    source = macros._macro_table_sql(table)
    order = quote_identifier(macros._row_id_column(table, None))
    chosen = [quote_identifier(name) for name in columns]
    if joined is not None:
        other, holder, extra = joined
        other = macros._physical_table(other)
        macros._validate_columns(other, extra)
        macros._validate_columns(table, (holder,))
        chosen += [quote_identifier(name) for name in extra]
        source += (
            f" LEFT JOIN {macros._macro_table_sql(other)} ON"
            f" {quote_identifier(macros._row_id_column(other, None))}"
            f" = {quote_identifier(holder)}"
        )
    if after is not None:
        condition, values = f"({condition}) AND {order} > ?", (*values, after)
    sql = f"SELECT {', '.join(chosen)} FROM {source} WHERE {condition} ORDER BY {order}"
    if limit is not None:
        sql, values = f"{sql} LIMIT ?", (*values, limit)
    return _fetch(macros, sql, values)


def columns_holding(
    macros: Any, table: str, columns: Sequence[str], values: Sequence[Any]
) -> list[tuple[Any, ...]]:
    """
    Read chosen columns of the rows whose first chosen column holds any of these values.

    Example:
        >>> columns_holding(db.macros, "stores", ("store_id", "store_name"), (1, 2))  # doctest: +SKIP
        [(1, 'Originals'), (2, 'Copies')]


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param columns: Its columns to return. The first is looked in and should be indexed.
    :param values: Different values to look for, of any number.
    :return: One tuple for each row, in no order.
    """
    table = macros._physical_table(table)
    macros._validate_columns(table, columns)
    chosen = [quote_identifier(name) for name in columns]
    found: list[tuple[Any, ...]] = []
    for start in range(0, len(values), 500):
        some = tuple(values[start : start + 500])
        found += _fetch(
            macros,
            f"SELECT {', '.join(chosen)} FROM {macros._macro_table_sql(table)}"
            f" WHERE {chosen[0]} IN ({', '.join('?' for _ in some)})",
            some,
        )
    return found


def ids_page(
    macros: Any,
    table: str,
    *,
    among: tuple[str, str, Sequence[str]] | None = None,
    offset: int = 0,
    limit: int | None = None,
) -> tuple[list[int], int]:
    """
    List some row IDs, lowest first, and count them all.

    Example:
        >>> ids_page(db.macros, "stores", limit=1)  # doctest: +SKIP
        ([1], 3)


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param among: A text column, what it means where it is empty, and the values it may have.
    :param offset: How many to leave out at the start.
    :param limit: Most IDs to list; None for all.
    :return: The IDs, and how many there are in all.
    """
    table = macros._physical_table(table)
    row_id = quote_identifier(macros._row_id_column(table, None))
    condition, values = "1 = 1", list[Any]()
    if among is not None:
        column, empty, allowed = among
        macros._validate_columns(table, (column,))
        condition = (
            f"COALESCE(NULLIF({quote_identifier(column)}, ''), ?)"
            f" IN ({', '.join('?' for _ in allowed)})"
        )
        values = [empty, *allowed]
    source = f"{macros._macro_table_sql(table)} WHERE {condition}"
    [(total,)] = _fetch(macros, f"SELECT COUNT(*) FROM {source}", values)
    listed = _fetch(
        macros,
        f"SELECT {row_id} FROM {source} ORDER BY {row_id} LIMIT ? OFFSET ?",
        (*values, int(total) if limit is None else limit, offset),
    )
    return [int(found) for (found,) in listed], int(total)


def rows_holding(
    macros: Any, table: str, column: str, values: Sequence[Any]
) -> list[Mapping[str, Any]]:
    """
    Read whole rows which hold any of a few values, in ID order.

    Example:
        >>> rows_holding(database.macros, "jobs", "job_state", ("failed",))  # doctest: +SKIP
        []


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param column: Column to look in, which should be indexed.
    :param values: Different values to look for.
    :return: The rows.
    """
    order = macros._row_id_column(macros._physical_table(table), None)
    rows = [
        row for value in values for row in macros.get_rows(table, where={column: value})
    ]
    return sorted(rows, key=lambda row: int(row[order]))


def ids_not_ending_with(
    macros: Any, table: str, id_column: str, text_column: str, ending: str
) -> list[int]:
    """
    Find rows whose text doesn't end as expected, leaving out rows with no text.

    Example:
        >>> ids_not_ending_with(db.macros, "stores", "store_id", "store_name", "s")  # doctest: +SKIP
        [2]


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param id_column: Column naming each row.
    :param text_column: Text column to check.
    :param ending: How the text should end.
    :return: IDs, lowest first.
    """
    table = macros._physical_table(table)
    macros._validate_columns(table, (id_column, text_column))
    name, text = quote_identifier(id_column), quote_identifier(text_column)
    rows = _fetch(
        macros,
        f"SELECT {name} FROM {macros._macro_table_sql(table)} WHERE {text} <> ''"
        f" AND SUBSTR({text}, LENGTH({text}) - {len(ending) - 1}) <> ? ORDER BY {name}",
        (ending,),
    )
    return [int(row[0]) for row in rows]


def has_repeats(macros: Any, table: str, column: str, other: str) -> bool:
    """
    Tell whether two rows hold the same value in a column, looking no further than the first.

    Example:
        >>> has_repeats(db.macros, "tag_work_links", "tag_work_link_work_id", "tag_work_link_tag_id")  # doctest: +SKIP
        True


    :param macros: The database's portable SQL macros.
    :param table: Table to read.
    :param column: Column whose values may repeat.
    :param other: Column which must not be NULL for a row to count, as in ``column``.
    :return: True if any value is in two rows or more.
    """
    table = macros._physical_table(table)
    macros._validate_columns(table, (column, other))
    name = quote_identifier(column)
    rows = _fetch(
        macros,
        f"SELECT 1 FROM {macros._macro_table_sql(table)} WHERE {name} IS NOT NULL"
        f" AND {quote_identifier(other)} IS NOT NULL"
        f" GROUP BY {name} HAVING COUNT(*) > 1 LIMIT 1",
        (),
    )
    return bool(rows)


def _fetch(macros: Any, sql: str, values: Sequence[Any]) -> list[tuple[Any, ...]]:
    """Run one read on the caller's connection, so that it sees an open transaction."""
    cursor = macros._macro_connection().execute(sql, tuple(values))
    try:
        return [tuple(row) for row in cursor]
    finally:
        cursor.close()


__all__ = [
    "columns_holding",
    "has_repeats",
    "ids_page",
    "ids_not_ending_with",
    "read_columns",
    "rows_holding",
]
