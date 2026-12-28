"""
Share schema-cache field naming, type metadata, ordering and link-record values.

These helpers retain schema declarations and caller payloads rather than
normalizing stored text or performing database reads. Database selection
returns a reference; the calling cache decides whether to retain it.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Callable, Iterable, Mapping
from copy import deepcopy
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Optional, cast
from uuid import UUID

from LiuXin_alpha.databases.api import DatabaseAPI
from LiuXin_alpha_plugins.api.database.schema import StorageTableSpec


def _column_type_map(spec: StorageTableSpec) -> dict[str, str]:
    """
    Describe each schema column using its declared type, affinity or fallback.

    Duplicate column names overwrite earlier entries. Type names are retained
    as supplied rather than normalized for a particular database driver.

    Example:
        A column with no declared type and affinity TEXT is reported as TEXT.


    :param spec: StorageTableSpec whose columns supply names and type metadata.
    :return: New dict from column name to first truthy declared_type/affinity, otherwise UNKNOWN.
    """
    return {
        col.name: col.declared_type or col.affinity or "UNKNOWN" for col in spec.columns
    }


def _default_value_column(spec: StorageTableSpec) -> Optional[str]:
    """
    Choose the first column outside the table's identity and bookkeeping roles.

    Skip names equal to id_column, parent_column, datestamp_column or
    scratch_column. Do not inspect data types or validate the fallback column.

    Example:
        A schema ordered as id, stamp, title with id/stamp assigned bookkeeping
        roles selects title; a table with only id falls back to id.


    :param spec: Table specification with ordered columns and optional role names.
    :return: First non-role column name, otherwise spec.id_column, possibly None.
    """
    skip = {
        spec.id_column,
        spec.parent_column,
        spec.datestamp_column,
        spec.scratch_column,
    }
    for col in spec.columns:
        if col.name not in skip:
            return col.name
    return spec.id_column


def _sort_key(value: Any) -> tuple[int, str]:
    """
    Order non-null values by string form and place None last.

    This is lexical ordering rather than numeric, locale or Unicode-normalized
    ordering. Different values with the same string form share a key.

    Example:
        >>> sorted([2, None, 10], key=_sort_key)
        [10, 2, None]


    :param value: Value converted with str unless it is None.
    :return: (0, string value) for non-null values, otherwise (1, empty string).
    """
    if value is None:
        return (1, "")
    return (0, str(value))


_IMMUTABLE = frozenset(
    {str, int, float, bool, bytes, type(None), datetime, date, Decimal, UUID}
)


def _copy_value[ValueT](value: ValueT) -> ValueT:
    """
    Copy a cached value, unless nobody could change it.

    Example:
        >>> _copy_value("Dune")
        'Dune'


    :param value: A value held by the cache.
    :return: The value itself if immutable, otherwise a deep copy.
    """
    return value if type(value) in _IMMUTABLE else deepcopy(value)


def _copy_row(row: Mapping[str, Any]) -> dict[str, Any]:
    """
    Copy a row so that changing the copy leaves the original alone.

    Example:
        >>> _copy_row({"work_id": 7, "work_title": "Dune"})
        {'work_id': 7, 'work_title': 'Dune'}


    :param row: Values by column.
    :return: An independent dictionary.
    """
    return {column: _copy_value(value) for column, value in row.items()}


def _current_rows(
    db: DatabaseAPI, table: str, row_ids: Iterable[int]
) -> dict[int, dict[str, Any]]:
    """
    Read selected rows as they are now, in one query where the database allows it.

    Reading each row alone opens a connection for each, which took most of the time
    of a write touching many rows.

    Example:
        >>> _current_rows(database, "works", {7, 9})  # doctest: +SKIP
        {7: {"work_id": 7, "work_title": "Dune"}}


    :param db: Attached database.
    :param table: Physical table to read.
    :param row_ids: Row IDs to read; duplicates collapse.
    :return: Independent row dictionaries by ID, leaving out rows which are gone.
    """
    wanted = sorted({int(row_id) for row_id in row_ids})
    read = getattr(getattr(db, "macros", None), "get_rows_by_ids", None)
    if callable(read):
        found = cast(Mapping[int, Mapping[str, Any]], read(table, wanted))
        convert = cast(
            Callable[..., dict[str, Any]] | None,
            getattr(getattr(db, "driver", None), "_row_to_dict", None),
        )
        if convert is None:
            return {row_id: dict(row) for row_id, row in found.items()}
        return {
            row_id: convert(table=table, headings=tuple(row), row=tuple(row.values()))
            for row_id, row in found.items()
        }
    rows = {row_id: db.get_row_from_id(table, row_id) for row_id in wanted}
    return {
        row_id: _copy_row(cast(dict[str, Any], row.row_dict))
        for row_id, row in rows.items()
        if row is not None
    }


def _ensure_db(
    current_db: DatabaseAPI | None,
    passed_db: DatabaseAPI | None = None,
) -> DatabaseAPI:
    """
    Choose an explicitly supplied database or retain the current attachment.

    Example:
        >>> current = object()
        >>> _ensure_db(current) is current
        True
        >>> _ensure_db(current, False)
        False


    :param current_db: Currently attached database, possibly None.
    :param passed_db: Override used whenever it is not None, including false-valued objects.
    :return: Selected database object unchanged; does not modify an attachment.
    :raises RuntimeError: Both database arguments are None.
    """
    db = passed_db if passed_db is not None else current_db
    if db is None:
        raise RuntimeError("Storage cache requires an attached database")
    return db


def _canonical_field_key(table_name: str, column_name: str) -> str:
    """
    Join table and column string forms into a qualified field key.

    Example:
        >>> _canonical_field_key("books", "title")
        'books.title'


    :param table_name: Table component inserted by string formatting.
    :param column_name: Column component inserted by string formatting.
    :return: table.column string without escaping, validation or whitespace stripping.
    """
    return f"{table_name}.{column_name}"


def _is_cacheable(spec: StorageTableSpec) -> bool:
    """
    Decide whether a cache may hold a table: a main table identified by whole numbers.

    Caches key every row by an integer. Workflow tables such as ``remote_files`` use
    text identities, so their readers go to the database instead. An identity whose
    type is not declared is taken to be an integer.
    """
    if not spec.is_main_table or spec.id_column is None:
        return False
    declared = _column_type_map(spec).get(spec.id_column) or ""
    return not any(kind in declared.upper() for kind in ("CHAR", "TEXT", "UUID"))


@dataclasses.dataclass(slots=True)
class _CachedLinkRecord:
    """
    Store one oriented link row with lookup and ordering metadata.

    src_id/dst_id are endpoint identities, row_dict is the retained row payload,
    and row_id is the optional physical link identity. link_type and priority
    are optional values normalized by the reader; sequence is the original row
    iteration index and breaks priority ties. This slotted dataclass is mutable
    and does not validate or copy constructor arguments.

    Example:
        >>> record = _CachedLinkRecord(1, 7, {"id": 9}, 9, "tag", 2.0, 0)
        >>> record.src_id, record.dst_id, record.sequence
        (1, 7, 0)
    """

    src_id: int
    dst_id: int
    row_dict: Mapping[str, Any]
    row_id: Optional[int]
    link_type: Optional[str]
    priority: Optional[float]
    sequence: int


__all__ = [
    "_CachedLinkRecord",
    "_canonical_field_key",
    "_column_type_map",
    "_copy_row",
    "_copy_value",
    "_default_value_column",
    "_ensure_db",
    "_is_cacheable",
    "_sort_key",
]
