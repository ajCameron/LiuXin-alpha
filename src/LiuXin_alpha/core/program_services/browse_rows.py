"""
Read rows for the browse and acquisition handlers through the configured read source.

These helpers list tables, read and search rows, follow relations and pick a
row's display text, using the read source's own lookups where it has them.
Read-source compatibility fallbacks can turn a missing capability or a selected
lookup failure into an empty collection, so the projections built on them are
not atomic snapshots.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.errors import CoreDispatchError

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def row_mapping(row: Any) -> dict[str, Any]:
    """
    Copy a Mapping row or its Mapping-valued row_dict attribute, rejecting other read-source values.

    Mapping support takes precedence over row_dict. Neither column names nor
    nested values are normalized; attribute/iteration errors remain visible.

    Example:
        >>> from types import SimpleNamespace
        >>> row_mapping(SimpleNamespace(row_dict={"work_id": 7}))
        {'work_id': 7}


    :param row: Mapping or row-like object exposing a Mapping row_dict.
    :return: Shallow dictionary copy of the selected row representation.
    :raises CoreDispatchError: With invalid_read_source_row if no supported row representation exists.
    """
    if isinstance(row, Mapping):
        return dict(row)
    values = getattr(row, "row_dict", None)
    if isinstance(values, Mapping):
        return dict(values)
    raise CoreDispatchError(
        "The read source returned a non-row value.",
        code="invalid_read_source_row",
    )


def table_names(runtime: CoreRuntime) -> set[str]:
    """
    Ask the read source for table names without forced refresh, retrying the call without keywords on TypeError.

    The retry also applies to internal TypeErrors, not just unsupported signatures.
    Missing/noncallable get_tables returns empty; final call and iteration failures
    propagate. Names are stringified without stripping or schema validation.

    Example:
        >>> from types import SimpleNamespace
        >>> table_names(SimpleNamespace(services=SimpleNamespace(read_source=object())))
        set()


    :param runtime: Runtime whose services supply the read source.
    :return: Set of advertised table names, or an empty set when enumeration is unsupported.
    """
    source = runtime.services.read_source
    method = getattr(source, "get_tables", None)
    if not callable(method):
        return set()
    try:
        values = cast(Iterable[object], method(force_refresh=False))
    except TypeError:
        values = cast(Iterable[object], method())
    return {str(value) for value in values}


def table_id_column(runtime: CoreRuntime, table: str) -> str:
    """
    Prefer the driver's ID-column method, falling back to a trailing-s-stripped table name plus _id.

    Method call/text-conversion Exceptions are suppressed, but attribute access
    can still raise. Successful values are trusted, including empty text or "None".
    The fallback removes every trailing s and is not a primary-key guarantee.

    Example:
        >>> from types import SimpleNamespace
        >>> table_id_column(SimpleNamespace(database=object()), "works")
        'work_id'


    :param runtime: Runtime whose database may expose driver_wrapper.get_id_column.
    :param table: Table name passed to the driver and used for heuristic fallback.
    :return: Driver-supplied ID-column text or the unvalidated naming heuristic.
    """
    wrapper = getattr(runtime.database, "driver_wrapper", None)
    method = getattr(wrapper, "get_id_column", None)
    if callable(method):
        try:
            return str(method(table))
        except Exception:
            pass
    return "{}_id".format(table.rstrip("s"))


def all_rows(runtime: CoreRuntime, table: str) -> list[dict[str, Any]]:
    """
    Materialize a bounded read-source table for the legacy browse projection.

    Missing/noncallable get_all_rows yields empty. The keyword retry can mask an
    internal TypeError from the first call; final-call, iteration, and row-shape
    errors propagate. A scan exceeding 10,000 rows fails before partial projection.

    Example:
        >>> from types import SimpleNamespace
        >>> all_rows(SimpleNamespace(services=SimpleNamespace(read_source=object())), "works")
        []


    :param runtime: Runtime whose read source may provide get_all_rows.
    :param table: Table name forwarded to both supported call shapes.
    :return: List of shallow row dictionaries in read-source order, or empty when unsupported.
    """
    source = runtime.services.read_source
    method = getattr(source, "get_all_rows", None)
    if not callable(method):
        return []
    from LiuXin_alpha.core.execution_bounds import bounded_table_rows

    rows = bounded_table_rows(source, table)
    return [row_mapping(row) for row in cast(Iterable[object], rows)]


def get_row(
    runtime: CoreRuntime,
    table: str,
    row_id: int,
) -> dict[str, Any] | None:
    """
    Read one row through the read source, returning None for an absent row or unsupported lookup capability.

    Backend and invalid-row errors propagate; this helper does not try the direct
    database or macro reader when the read source cannot supply a row.

    Example:
        >>> from types import SimpleNamespace
        >>> get_row(SimpleNamespace(services=SimpleNamespace(read_source=object())), "works", 7) is None
        True


    :param runtime: Runtime whose read source may implement get_row_from_id.
    :param table: Table name forwarded without validation.
    :param row_id: Identity forwarded without further conversion.
    :return: Shallow row dictionary or None when lookup is unsupported or reports absence.
    """
    method = getattr(runtime.services.read_source, "get_row_from_id", None)
    if not callable(method):
        return None
    row = method(table, row_id)
    return None if row is None else row_mapping(row)


def search_rows(
    runtime: CoreRuntime,
    table: str,
    column: str,
    value: Any,
) -> list[dict[str, Any]]:
    """
    Try read-source search, falling back on any ordinary call/iteration/row-projection failure to an equality scan.

    A successful empty search is final. The fallback fully reads the table and
    compares row.get(column) == value, which need not match backend search semantics.
    Fallback failures propagate; a missing all-rows capability can instead yield empty.

    Example:
        >>> rows = search_rows(runtime, "items", "item_manifestation_id", 7)  # doctest: +SKIP


    :param runtime: Runtime providing read-source search and optional full-table access.
    :param table: Table searched or scanned.
    :param column: Exact row key and backend search-column argument.
    :param value: Search value, forwarded unchanged and compared directly in the fallback.
    :return: Shallow matching row dictionaries in successful search or fallback scan order.
    """
    method = getattr(runtime.services.read_source, "search", None)
    if callable(method):
        try:
            rows = cast(Iterable[object], method(table, column, value))
            return [row_mapping(row) for row in rows]
        except Exception:
            pass
    return [row for row in all_rows(runtime, table) if row.get(column) == value]


def _ranked_candidates(
    runtime: CoreRuntime, row: Mapping[str, Any]
) -> list[tuple[int, str, Any]]:
    """
    Rank the tables whose shortest ID-like heading has a value in a row mapping.

    A table ranks higher the more row keys start with its singular prefix; ties
    fall back to reverse table-name order once sorted. Heading lookup failures
    and tables without an ID-like heading are skipped.

    Example:
        >>> ranked = _ranked_candidates(runtime, {"work_id": 7, "work_title": "A"})  # doctest: +SKIP


    :param runtime: Runtime whose read source lists tables and their column headings.
    :param row: Source mapping whose key/ID patterns may identify a richer database row.
    :return: Unsorted (rank, table, row ID) candidates.
    """
    ranked: list[tuple[int, str, Any]] = []
    source = runtime.services.read_source
    # One schema read serves every table. A cache rebuilds its whole column map on each
    # heading lookup, so asking table by table grows with the square of the schema.
    schema: Mapping[str, Iterable[object]] = {}
    schema_getter = getattr(source, "get_tables_and_columns", None)
    if callable(schema_getter):
        try:
            schema = cast(Mapping[str, Iterable[object]], schema_getter())
        except Exception:
            schema = {}
    heading_getter = getattr(source, "get_column_headings", None)
    for candidate in table_names(runtime):
        try:
            columns = schema.get(candidate)
            if columns is None and callable(heading_getter):
                columns = cast(Iterable[object], heading_getter(candidate))
            headings = {str(value) for value in columns or ()}
        except Exception:
            headings = set()
        id_candidates = sorted(
            (value for value in headings if value == "id" or value.endswith("_id")),
            key=len,
        )
        if not id_candidates:
            continue
        id_column = id_candidates[0]
        row_id = row.get(id_column)
        if row_id is None:
            continue
        prefix = candidate.rstrip("s") + "_"
        rank = sum(1 for key in row if str(key).startswith(prefix))
        ranked.append((rank, candidate, row_id))
    return ranked


def _database_row(runtime: CoreRuntime, row: Mapping[str, Any]) -> Any:
    """
    Reconstruct the database row a mapping came from, or return the mapping itself.

    Candidates are tried best-ranked first; a lookup failure or a missing row moves
    on to the next. Without a database get_row_from_id, nothing is tried.

    Example:
        >>> target = _database_row(runtime, {"work_id": 7})  # doctest: +SKIP


    :param runtime: Runtime whose database may look rows up by ID.
    :param row: Source mapping whose key/ID patterns may identify a richer database row.
    :return: The first database row found, or the original mapping.
    """
    getter = getattr(runtime.database, "get_row_from_id", None)
    if not callable(getter):
        return row
    for _rank, candidate, row_id in sorted(
        _ranked_candidates(runtime, row), reverse=True
    ):
        try:
            candidate_row = getter(candidate, int(row_id))
        except Exception:
            continue
        if candidate_row is not None:
            return candidate_row
    return row


def related_rows(
    runtime: CoreRuntime,
    row: Mapping[str, Any],
    table: str,
    *,
    source_table: str | None = None,
) -> list[dict[str, Any]]:
    """
    Resolve related rows, optionally reconstructing a database row through heuristic identity/column matching first.

    Candidate tables use their shortest ID-like heading and rank by matching row-key
    prefixes, then reverse tuple order. Heading/direct-row lookup failures are
    skipped. A relation-call Exception retries the original mapping if reconstruction
    changed the target; otherwise failure or missing capability yields empty.
    Result iteration and row projection occur outside those catches and can raise.

    Example:
        >>> rows = related_rows(runtime, work_row, "series")  # doctest: +SKIP


    :param runtime: Runtime providing read-source relationship access and optional database-row reconstruction.
    :param row: Source mapping whose key/ID patterns may identify a richer database row.
    :param table: Secondary table passed to get_interlinked_rows.
    :param source_table: Table the row came from, where known: the read source then finds the row itself, instead of the database guessing from its columns.
    :return: Shallow related-row dictionaries in source order, possibly empty after suppressed lookup failures.
    """
    method = getattr(
        runtime.services.read_source,
        "get_interlinked_rows",
        None,
    )
    if not callable(method):
        return []
    target = None
    if source_table is not None:
        row_id = row.get(table_id_column(runtime, source_table))
        getter = getattr(runtime.services.read_source, "get_row_from_id", None)
        if row_id is not None and callable(getter):
            target = getter(source_table, int(row_id))
    if target is None:
        target = _database_row(runtime, row)
    try:
        rows = method(target_row=target, secondary_table=table)
    except Exception:
        if target is row:
            return []
        try:
            rows = method(target_row=row, secondary_table=table)
        except Exception:
            return []
    return [row_mapping(value) for value in cast(Iterable[object], rows)]


def category_related_rows(
    runtime: CoreRuntime,
    table: str,
    row_id: int,
    related_table: str,
) -> list[dict[str, Any]]:
    """Read a known category endpoint without guessing its table or hiding failures."""
    source = runtime.services.read_source
    row = source.get_row_from_id(table, row_id)
    if row is None or related_table not in table_names(runtime):
        return []
    return [
        row_mapping(value)
        for value in source.get_interlinked_rows(
            target_row=row, secondary_table=related_table
        )
    ]


def interlinked_tables(
    runtime: CoreRuntime,
    table: str,
) -> list[str]:
    """
    Use driver's interlinked-table names when possible, otherwise return a fixed set of available candidate tables.

    Successful driver results are stringified, deduplicated, sorted, and exclude
    the source table. Call/iteration Exceptions trigger fallback. The fallback
    preserves its fixed order and does not exclude table itself or prove a link exists.

    Example:
        >>> tables = interlinked_tables(runtime, "works")  # doctest: +SKIP


    :param runtime: Runtime providing driver relationship introspection or read-source table enumeration.
    :param table: Source table passed to driver introspection.
    :return: Linked table names, or available names from the fixed agents/expressions/files/images/items/labels/series/tags fallback.
    """
    wrapper = getattr(runtime.database, "driver_wrapper", None)
    method = getattr(wrapper, "getinterlinked_tables", None)
    if callable(method):
        try:
            values = cast(Iterable[object], method(table))
            return sorted({str(value) for value in values if str(value) != table})
        except Exception:
            pass
    return [
        value
        for value in (
            "agents",
            "expressions",
            "files",
            "images",
            "items",
            "labels",
            "series",
            "tags",
        )
        if value in table_names(runtime)
    ]


def label_columns(table: str) -> tuple[str, ...]:
    """
    Name the columns which may hold a row's display text, the preferred one first.

    Example:
        >>> label_columns("works")[0]
        'work_title'


    :param table: Table name, whose singular is taken by removing every trailing s.
    :return: Column names, most of which the table will not have.
    """
    stem = table.rstrip("s")
    return {
        "labels": ("label_text", "label"),
        "agents": ("agent_canonical_name", "agent_name"),
        "human_agents": ("agent_canonical_name", "agent_name"),
        "org_agents": ("agent_canonical_name", "agent_name"),
    }.get(table, ()) + (
        f"{stem}_title",
        f"{stem}_name",
        f"{stem}_label",
        f"{stem}_value",
        "title",
        "name",
        "label",
        "tag",
        "series",
    )


def primary_text(table: str, row: Mapping[str, Any]) -> str:
    """
    Prefer canonical Agent names and label text, then generic display fields and a table/ID fallback.

    Only None and the empty string are skipped; zero, whitespace, and other
    non-string values are stringified. Generic suffix matches follow row order.
    Table-derived names remove all trailing s characters, not linguistic plurals.

    Example:
        >>> primary_text("works", {"work_title": "A Book", "name": "fallback"})
        'A Book'


    :param table: Table name used to derive preferred field prefixes and the fallback label.
    :param row: Mapping containing possible label and ID columns.
    :return: Selected value as text, or a title-cased table stem and optional heuristic ID.
    """
    stem = table.rstrip("s")
    for key in label_columns(table):
        value = row.get(key)
        if value not in (None, ""):
            return str(value)
    for key, value in row.items():
        if key.endswith(("_title", "_name", "_label")) and value not in (None, ""):
            return str(value)
    return "{} {}".format(
        table.rstrip("s").replace("_", " ").title(), row.get(f"{stem}_id", "")
    )
