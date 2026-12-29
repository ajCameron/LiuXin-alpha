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
    return _fetch(
        macros,
        f"SELECT {', '.join(chosen)} FROM {source} WHERE {condition} ORDER BY {order}",
        values,
    )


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


__all__ = ["has_repeats", "ids_not_ending_with", "read_columns", "rows_holding"]
