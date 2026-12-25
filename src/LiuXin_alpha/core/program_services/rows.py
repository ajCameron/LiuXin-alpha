"""
Read schemas, single rows and relation rows for Core.

Reads use the configured read source and return transport-safe records. The
row helpers here are shared with ``row_queries`` and ``row_admin``. Request
shapes are declared by the ``rows`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import (
    _payload,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


# Todo: Definitely a util of some sort - possibly in core.utils. But not here
def row_values(row: Any) -> dict[str, Any]:
    """
    Copy row fields from Mapping, row_dict, or keys/__getitem__ support in that precedence order.

    Only the keys-based fallback stringifies keys, potentially overwriting earlier
    collisions. Attribute, key iteration, and item lookup failures propagate.

    Example:
        >>> from types import SimpleNamespace
        >>> row_values(SimpleNamespace(row_dict={"work_id": 7}))
        {'work_id': 7}


    :param row: Mapping, row-like object, or keys/item-access object returned by a read source.
    :return: Shallow dictionary of row fields; nested values remain unconverted.
    :raises CoreDispatchError: If no supported row representation is available.
    """
    if isinstance(row, Mapping):
        return dict(row)
    values = getattr(row, "row_dict", None)
    if isinstance(values, Mapping):
        return dict(values)
    keys = getattr(row, "keys", None)
    get_item = getattr(row, "__getitem__", None)
    if callable(keys) and callable(get_item):
        raw_keys = keys()
        if isinstance(raw_keys, Iterable):
            return {str(key): get_item(key) for key in raw_keys}
    raise CoreDispatchError(
        f"Read source returned a non-row value: {type(row).__name__}."
    )


# Todo: Simple dict might not be the best to characterize the schema for a table? This should be a solved problem in one of the orm libraries.
# Todo: Find one MIT liscenced and use their code?
# Todo: General review - do all these methods need to be semi private?
def table_schema(
    runtime: CoreRuntime,
    table: str,
    *,
    include_relations: bool = True,
) -> dict[str, Any]:
    """
    Describe table columns, heuristic ID, view status, optional relationships, and the adapter's advisory write flag.

    Heading reads must succeed. View lookup errors default to non-view; ID
    lookup is attempted only with an ID-like heading and falls back to the first
    such heading in source order. Relationship errors yield empty. Writable is
    false only for detected views or database_version/languages, not a backend
    permission check or a guard automatically applied by mutation handlers.

    Example:
        >>> schema = table_schema(runtime, "works", include_relations=False)  # doctest: +SKIP


    :param runtime: Runtime whose database and driver wrapper supply schema introspection.
    :param table: Table name passed through without independent existence validation here.
    :param include_relations: Whether to call relationship introspection; false returns an empty related_tables list.
    :return: Table description with ordered columns, ID hint, flags, write-block explanation, and sorted relationship names.
    """
    database = runtime.services.database
    wrapper = database.driver_wrapper
    columns = [str(value) for value in database.get_column_headings(table)]
    try:
        is_view = bool(wrapper.is_view(table))
    except Exception:
        is_view = False
    id_column: str | None = None
    obvious_ids = [
        column for column in columns if column == "id" or column.endswith("_id")
    ]
    if obvious_ids:
        try:
            id_column = str(wrapper.get_id_column(table))
        except Exception:
            id_column = obvious_ids[0]
    related_tables: list[str] = []
    if include_relations:
        try:
            related_tables = sorted(
                str(value)
                for value in wrapper.get_interlinked_tables(table)
                if str(value) != table
            )
        except Exception:
            related_tables = []
    write_block_reason: str | None = None
    if is_view:
        write_block_reason = "Views and compatibility surfaces are read-only."
    elif table in {"database_version", "languages"}:
        write_block_reason = "This table is managed reference data and is read-only."
    return {
        "name": table,
        "columns": columns,
        "id_column": id_column,
        "is_view": is_view,
        "writable": write_block_reason is None,
        "write_block_reason": write_block_reason,
        "related_tables": related_tables,
        "relations_included": include_relations,
    }


def schema_tables(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Describe every database-advertised table in sorted name order without loading relationship metadata.

    Names are stringified but not deduplicated. A failure describing any table
    aborts the result; no read-source capability check is performed separately.

    Example:
        >>> result = schema_tables(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying database table enumeration and schema introspection.
    :param query: Query envelope, ignored; no filters or include-relations option is consumed.
    :return: Ordered tables descriptions and count of enumerated names.
    """
    del query
    tables = sorted(str(value) for value in runtime.services.database.get_tables())
    return {
        "tables": [
            table_schema(
                runtime,
                table,
                include_relations=False,
            )
            for table in tables
        ],
        "count": len(tables),
    }


# Todo: Same problem - we need a better return class for this?
def schema_table(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Require a database-advertised table name and describe its columns and relationships.

    Example:
        >>> schema = schema_table(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying the database's table names and schema methods.
    :param query: Query with required stripped, case-sensitive table text.
    :return: Single schema description including relationship introspection and advisory writability.
    :raises CoreDispatchError: If table text is absent/blank or not among advertised names.
    """
    table = _required_text(_payload(query), "table")
    tables = {str(value) for value in runtime.services.database.get_tables()}
    if table not in tables:
        raise CoreDispatchError(f"Unknown readable table: {table!r}.")
    return table_schema(
        runtime,
        table,
        include_relations=True,
    )


# Todo: Surely we have either a better class for the return of this, or we should create a better class for this in databases
def row_record(
    runtime: CoreRuntime,
    table: str,
    row: Any,
    *,
    projection: Sequence[str] = (),
) -> dict[str, Any]:
    """
    Project row values into a table/row_id/values record, preserving the ID column even with a field projection.

    ID lookup errors fall back to the first ID-like row key, then literal id.
    Missing projected fields become None. Exposed row_id is int-converted when
    present, while its value inside values remains the original object; malformed
    or textual nonnumeric IDs therefore raise during record construction.

    Example:
        >>> from types import SimpleNamespace
        >>> runtime = SimpleNamespace(services=SimpleNamespace(database=object()))
        >>> row_record(runtime, "works", {"id": "7", "title": "A Book"}, projection=("title",))["row_id"]
        7


    :param runtime: Runtime providing optional driver ID-column introspection.
    :param table: Table label and driver introspection argument.
    :param row: Value accepted by row_values.
    :param projection: Field names to retain; empty keeps all fields and nonempty always retains/adds the ID column.
    :return: New record with integer-or-None row_id and shallow raw/projected values.
    """
    values = row_values(row)
    try:
        id_column = str(runtime.services.database.driver_wrapper.get_id_column(table))
    except Exception:
        id_column = next(
            (key for key in values if str(key) == "id" or str(key).endswith("_id")),
            "id",
        )
    if projection:
        projected = {str(name): values.get(str(name)) for name in projection}
        if id_column not in projected:
            projected[id_column] = values.get(id_column)
        values = projected
    raw_id = values.get(id_column)
    return {
        "table": table,
        "row_id": None if raw_id is None else int(raw_id),
        "values": values,
    }


# Todo: Likewise - perhaps even a CoreRowReturn class if there's nothing suitable in the DB
# Todo: Overuse of mappings in general, where dataclasses would be better
def rows_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read one row through the selected read source and project it, treating None as ordinary absence.

    complete is always True. The source label depends on whether a cache is
    configured, not on a fresh measurement of where this particular read ran.

    Example:
        >>> result = rows_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing read-source row lookup, schema introspection, and optional cache identity.
    :param query: Query with required table text and integer row_id, excluding bool.
    :return: record (possibly None), complete=True, and cache/database source label.
    """
    payload = _payload(query)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    row = runtime.services.read_source.get_row_from_id(table, row_id)
    return {
        "record": (None if row is None else row_record(runtime, table, row)),
        "complete": True,
        "source": ("cache" if runtime.services.cache is not None else "database"),
    }


def relations_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List related rows and optionally raw link rows for one read-source row.

    Missing primary rows yield empty complete lists without a source label.
    type_filter applies to related rows but not to optional link_rows, which
    can therefore describe a broader set of links. No paging is applied.
    A populated result's source label reflects cache configuration, not a probe.

    Example:
        >>> links = relations_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying row/relation reads and record projection.
    :param query: Query with table, row_id, related_table, optional type_filter, and boolean include_link_rows.
    :return: records, link_records, complete=True, and a source label when the primary row exists.
    """
    payload = _payload(query)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    source = runtime.services.read_source
    row = source.get_row_from_id(table, row_id)
    if row is None:
        return {
            "records": [],
            "link_records": [],
            "complete": True,
        }
    type_filter = payload.get("type_filter")
    related_rows = source.get_interlinked_rows(
        target_row=row,
        secondary_table=related_table,
        type_filter=(None if type_filter is None else str(type_filter)),
    )
    link_rows: Sequence[Any] = ()
    if boolean(payload, "include_link_rows", False):
        link_rows = source.get_interlink_rows(
            primary_row=row,
            secondary_table=related_table,
        )
    return {
        "records": [
            row_record(runtime, related_table, related) for related in related_rows
        ],
        "link_records": [
            row_record(
                runtime,
                str(getattr(link, "table", "") or "link"),
                link,
            )
            for link in link_rows
        ],
        "complete": True,
        "source": ("cache" if runtime.services.cache is not None else "database"),
    }
