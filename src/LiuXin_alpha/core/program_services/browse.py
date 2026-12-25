"""
Project Works and their categories for Core clients.

Category source selection, counts and entity pages are owned here for every
surface. Failed or incomplete category reads propagate. Paging happens after
full reads and projection. Outer Core dispatch supplies wire encoding; this
module does not render a UI or start a transport server. Request shapes are
declared by the ``browse`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean, integer_value
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.program_services.browse_rows import (
    all_rows,
    get_row,
    primary_text,
    related_rows,
    row_mapping,
    table_id_column,
    table_names,
)
from LiuXin_alpha.core.program_services.payloads import _payload
from LiuXin_alpha.core.program_services.row_queries import rows_query
from LiuXin_alpha.core.program_services.work_files import work_files, work_item_ids
from LiuXin_alpha.core.queries import CoreQuery

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime

_CATEGORY_TABLES: dict[str, tuple[str, ...]] = {
    "authors": ("agents", "human_agents", "org_agents"),
    "tags": ("tags", "labels"),
    "series": ("series",),
}


def _category_count(runtime: CoreRuntime, table: str) -> int:
    """Count without materializing rows, retaining structured cache capability errors."""
    source = runtime.services.read_source
    if not callable(getattr(source, "query_cache", None)):
        return int(source.get_record_count(table))
    result = rows_query(runtime, CoreQuery("rows.query", {"table": table, "limit": 0}))
    _require_complete_category_read(result, table)
    return int(result["total_count"])


def _require_complete_category_read(result: Mapping[str, Any], table: str) -> None:
    """Reject incomplete provider results instead of advertising partial totals."""
    if not result["complete"]:
        raise CoreDispatchError(
            "The configured read source returned an incomplete category query.",
            code="read_query_unavailable",
            details={"table": table, "reason": "incomplete"},
        )


def _category_tables(runtime: CoreRuntime, category: str) -> list[str]:
    """Select category sources once for the catalogue, never per linked Work.

    Populated tags take precedence; empty tags yield to an available labels
    table. A tags-only catalogue retains its empty source. Count failures
    propagate instead of silently changing the selected family.
    """
    available = table_names(runtime)
    selected = [table for table in _CATEGORY_TABLES[category] if table in available]
    if category == "tags" and selected == ["tags", "labels"]:
        return ["tags" if _category_count(runtime, "tags") > 0 else "labels"]
    return selected


def _category_related_rows(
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


def _interlinked_tables(
    runtime: CoreRuntime,
    table: str,
) -> list[str]:
    """
    Use driver's interlinked-table names when possible, otherwise return a fixed set of available candidate tables.

    Successful driver results are stringified, deduplicated, sorted, and exclude
    the source table. Call/iteration Exceptions trigger fallback. The fallback
    preserves its fixed order and does not exclude table itself or prove a link exists.

    Example:
        >>> tables = _interlinked_tables(runtime, "works")  # doctest: +SKIP


    :param runtime: Runtime providing driver relationship introspection or read-source table enumeration.
    :param table: Source table passed to driver introspection.
    :return: Linked table names, or available names from the fixed agents/expressions/files/images/items/labels/series/tags fallback.
    """
    wrapper = getattr(runtime.database, "driver_wrapper", None)
    method = getattr(wrapper, "get_interlinked_tables", None)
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


def _flatten(value: object) -> str:
    """
    Flatten Mapping values and non-string Sequences into space-joined, casefolded search text.

    Keys are excluded. Sets/generators and bytes are stringified rather than
    iterated; None contributes empty text. No cycle or output-size guard is present.

    Example:
        >>> _flatten({"title": "Straße", "tags": ["SCIENCE", None]})
        'strasse science '


    :param value: Row or nested scalar/container data whose values should be searched.
    :return: Casefolded textual projection with sequence/mapping boundaries represented by spaces.
    """
    if value is None:
        return ""
    if isinstance(value, Mapping):
        return " ".join(_flatten(item) for item in value.values())
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return " ".join(_flatten(item) for item in value)
    return str(value).casefold()


def _work_summary(
    runtime: CoreRuntime,
    row: Mapping[str, Any],
    *,
    related: Mapping[str, Sequence[Mapping[str, Any]]] | None = None,
    tag_tables: Sequence[str] | None = None,
) -> dict[str, Any]:
    """
    Project a Work using the catalogue-wide tag source shared with browse counts.

    Author rows from agents/human_agents/org_agents are concatenated without
    deduplication. Tags use the globally selected family even when this Work
    only has labels. Tag read failures propagate; other relationships retain
    the compatibility helper's existing fallback policy.

    Example:
        >>> summary = _work_summary(runtime, work_row)  # doctest: +SKIP


    :param runtime: Runtime providing relationship reads and ID-column discovery for the participating tables.
    :param row: Work row mapping, copied shallowly into the record field.
    :return: work_id/title/authors/series/tags/record dictionary; relationship order follows source iteration.
    """
    work_id: Any = row.get(table_id_column(runtime, "works"))
    related = related or {}

    def relations(table: str) -> Sequence[Mapping[str, Any]]:
        return related[table] if table in related else related_rows(runtime, row, table)

    authors: list[dict[str, Any]] = []
    for table in _CATEGORY_TABLES["authors"]:
        for author_row in relations(table):
            authors.append(
                {
                    "id": author_row.get(table_id_column(runtime, table)),
                    "table": table,
                    "name": primary_text(table, author_row),
                }
            )
    series = [
        {
            "id": value.get(table_id_column(runtime, "series")),
            "name": primary_text("series", value),
        }
        for value in relations("series")
    ]
    tag_rows = [
        {
            "id": value.get(table_id_column(runtime, table)),
            "table": table,
            "name": primary_text(table, value),
        }
        for table in (
            tag_tables if tag_tables is not None else _category_tables(runtime, "tags")
        )
        for value in (
            related[table]
            if table in related
            else _category_related_rows(runtime, "works", int(work_id), table)
        )
    ]
    return {
        "work_id": work_id,
        "title": primary_text("works", row),
        "authors": authors,
        "series": series,
        "tags": tag_rows,
        "record": dict(row),
    }


def _work_summaries(
    runtime: CoreRuntime, rows: Sequence[Mapping[str, Any]]
) -> list[dict[str, Any]]:
    """Enrich only the visible Work page using the selected source's batch reads.

    Cache adapters without grouped traversal retain their own scalar reads.
    Author/Series compatibility failures still use the existing fallback;
    failures in the authoritative tag family propagate.
    """
    if not rows:
        return []
    tag_tables = _category_tables(runtime, "tags")
    reader = getattr(runtime.services.read_source, "get_interlinked_rows_bulk", None)
    groups: dict[str, Any] = {}
    if callable(reader):
        available = table_names(runtime)
        owners = [int(row[table_id_column(runtime, "works")]) for row in rows]
        for table in (*_CATEGORY_TABLES["authors"], "series", *tag_tables):
            if table not in available:
                groups[table] = dict.fromkeys(owners, ())
                continue
            try:
                groups[table] = reader("works", owners, table)
            except Exception:
                if table in tag_tables:
                    raise
    return [
        _work_summary(
            runtime,
            row,
            related={
                table: tuple(
                    row_mapping(value)
                    for value in owners[int(row[table_id_column(runtime, "works")])]
                )
                for table, owners in groups.items()
            },
            tag_tables=tag_tables,
        )
        for row in rows
    ]


def browse_categories(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Return category counts and their authoritative entity-table selections.

    An optional category limits the read to that category. Counts use the
    source count operation (a structured query for caches) without projecting
    rows or reading relationships.
    Tags and labels are alternative sources, never summed. Reads are fresh
    but not an atomic snapshot; source and transport failures propagate.

    Example:
        >>> result = browse_categories(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose read source supplies the category tables and counts.
    :param query: Query with an optional category name selecting one category.
    :return: Category counts with each category's authoritative entity-table selection.
    """
    requested = str(_payload(query).get("category") or "").strip().lower()
    kinds = [requested] if requested else ["all", "newest", *_CATEGORY_TABLES]
    available = table_names(runtime)
    counts: dict[str, int] = {}
    records = []
    for category in kinds:
        if category in {"all", "newest"}:
            selected = ["works"] if "works" in available else []
        elif category in _CATEGORY_TABLES:
            selected = _category_tables(runtime, category)
        else:
            raise CoreDispatchError(f"Unknown browse category `{category}`.")
        for table in selected:
            if table not in counts:
                counts[table] = _category_count(runtime, table)
        entry: dict[str, Any] = {
            "category": category,
            "label": "All works" if category == "all" else category.title(),
            "count": sum(counts[table] for table in selected),
            "entity_category": category in _CATEGORY_TABLES,
        }
        if category in _CATEGORY_TABLES:
            entry["tables"] = selected
        records.append(entry)
    return {"categories": records}


def browse_category_items(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Page fully projected Works or category entities after reading, counting relationships, and sorting in memory.

    limit/offset default to 100/0, require integers, and clamp to 0..1,000/nonnegative.
    ascending defaults True. For all/newest, recent/newest sorting uses reverse=
    ascending, so True puts larger Work IDs first; this differs from works().
    Other Work sorts use casefolded titles. Entity popularity sorts by Work count
    then label; other sorts use labels. Unknown sort tokens fall back to text sort.
    Entity sources share categories() selection, including global tag preference.
    Failed or incomplete entity reads propagate; no partial page is published.

    Example:
        >>> result = browse_category_items(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing full category/Work reads, relationship counts, and summary projection.
    :param query: Query with required category (all/newest/authors/tags/series), optional limit/offset/sort, boolean ascending, and optional case-insensitive text label filter.
    :return: Category, paged records, full projected total_count, normalized pagination, and end-of-result complete flag.
    :raises CoreDispatchError: If the stripped/lowercased category token is unknown; conversion/backend failures may also propagate.
    """
    payload = _payload(query)
    category = str(payload.get("category") or "").strip().lower()
    if category not in {*_CATEGORY_TABLES, "all", "newest"}:
        raise CoreDispatchError(f"Unknown browse category `{category}`.")
    limit = max(0, min(integer_value(payload.get("limit", 100), "limit"), 1_000))
    offset = max(0, integer_value(payload.get("offset", 0), "offset"))
    ascending = boolean(payload, "ascending", True)
    sort = str(payload.get("sort") or "name").strip().lower()
    text = str(payload.get("text") or "").casefold()
    if category in {"all", "newest"}:
        works = all_rows(runtime, "works")
        if text:
            works = [
                row for row in works if text in primary_text("works", row).casefold()
            ]
        if category == "newest" or sort == "recent":
            works.sort(
                key=lambda row: int(row.get("work_id") or 0),
                reverse=ascending,
            )
        else:
            works.sort(
                key=lambda row: primary_text("works", row).casefold(),
                reverse=not ascending,
            )
        visible = _work_summaries(runtime, works[offset : offset + limit])
        return {
            "category": category,
            "records": visible,
            "total_count": len(works),
            "limit": limit,
            "offset": offset,
            "complete": offset + len(visible) >= len(works),
        }
    else:
        records = []
        for table in _category_tables(runtime, category):
            result = rows_query(runtime, CoreQuery("rows.query", {"table": table}))
            _require_complete_category_read(result, table)
            count_reader: Callable[..., Mapping[int, int]] | None = getattr(
                runtime.services.read_source, "get_interlinked_counts_bulk", None
            )
            work_counts: Mapping[int, int] | None = None
            if callable(count_reader) and "works" in table_names(runtime):
                work_counts = count_reader(
                    table,
                    [
                        int(record["values"][table_id_column(runtime, table)])
                        for record in result["records"]
                    ],
                    "works",
                )
            for record in result["records"]:
                row = record["values"]
                row_id = row.get(table_id_column(runtime, table))
                work_count = (
                    work_counts[int(row_id)]
                    if work_counts is not None
                    else len(
                        _category_related_rows(runtime, table, int(row_id), "works")
                    )
                )
                records.append(
                    {
                        "category": category,
                        "table": table,
                        "id": row_id,
                        "label": primary_text(table, row),
                        "work_count": work_count,
                        "record": row,
                    }
                )
        if text:
            records = [
                row for row in records if text in str(row.get("label") or "").casefold()
            ]
        if sort == "popularity":
            records.sort(
                key=lambda row: (
                    int(row.get("work_count") or 0),
                    str(row.get("label") or "").casefold(),
                ),
                reverse=not ascending,
            )
        else:
            records.sort(
                key=lambda row: str(row.get("label") or "").casefold(),
                reverse=not ascending,
            )
    visible = records[offset : offset + limit]
    return {
        "category": category,
        "records": visible,
        "total_count": len(records),
        "limit": limit,
        "offset": offset,
        "complete": offset + len(visible) >= len(records),
    }


def browse_works(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Page Work summaries selected by category identity and raw-row text, then sorted by title or numeric ID.

    Category defaults all. Entity categories choose the first candidate table
    containing category_id within the selected category sources and return empty
    if none does; matching is not merged
    across tables. Text searches flattened raw row values before author/tag
    enrichment. Recent sorting uses Work ID, not timestamps. Newest defaults
    to descending recent order; otherwise defaults are ascending title order.
    All matching rows are projected before pagination.

    Example:
        >>> result = browse_works(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing Work/category reads, relationship lookup, and summary projection.
    :param query: Query with optional category/category_id/text/sort/ascending and int-coerced limit/offset (defaults 100/0, clamped to 0..1,000/nonnegative).
    :return: Paged Work records, full post-text-filter count, pagination values, and end-of-result complete flag.
    :raises CoreDispatchError: For unknown category or invalid required entity ID; lower-level read/conversion errors propagate.
    """
    payload = _payload(query)
    category = str(payload.get("category") or "all").strip().lower()
    text = str(payload.get("text") or "").strip().casefold()
    limit = max(0, min(integer_value(payload.get("limit", 100), "limit"), 1_000))
    offset = max(0, integer_value(payload.get("offset", 0), "offset"))
    ascending = boolean(payload, "ascending", category != "newest")
    sort = (
        str(payload.get("sort") or ("recent" if category == "newest" else "title"))
        .strip()
        .lower()
    )
    if category in _CATEGORY_TABLES:
        category_id = _required_int(payload, "category_id")
        table = next(
            (
                value
                for value in _category_tables(runtime, category)
                if get_row(runtime, value, category_id) is not None
            ),
            None,
        )
        category_row = None if table is None else get_row(runtime, table, category_id)
        rows = (
            []
            if category_row is None
            else _category_related_rows(runtime, str(table), category_id, "works")
        )
    elif category in {"all", "newest"}:
        rows = all_rows(runtime, "works")
    else:
        raise CoreDispatchError(f"Unknown browse category `{category}`.")
    if text:
        rows = [row for row in rows if text in _flatten(row)]
    if sort == "recent":
        rows.sort(
            key=lambda row: int(row.get("work_id") or 0),
            reverse=not ascending,
        )
    else:
        rows.sort(
            key=lambda row: primary_text("works", row).casefold(),
            reverse=not ascending,
        )
    visible = _work_summaries(runtime, rows[offset : offset + limit])
    return {
        "records": visible,
        "total_count": len(rows),
        "limit": limit,
        "offset": offset,
        "complete": offset + len(visible) >= len(rows),
    }


def browse_work(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Project one Work with nonempty related-table rows, associated Item IDs, and unresolved file/Replica listings.

    A missing row or unsupported read-source lookup returns only work=None.
    Related tables use driver discovery or the fixed compatibility fallback.
    Independent relationship/format reads are not an atomic snapshot, and
    formats here lack the added resolution field supplied by acquisition_formats.

    Example:
        >>> result = browse_work(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing Work lookup, relationship introspection, and legacy/managed file metadata.
    :param query: Query with required integer work_id, excluding None/bool.
    :return: work=None alone for absence; otherwise work summary, related mapping, sorted Item IDs, and format listings.
    """
    work_id = _required_int(_payload(query), "work_id")
    row = get_row(runtime, "works", work_id)
    if row is None:
        return {"work": None}
    related: dict[str, list[dict[str, Any]]] = {}
    for table in _interlinked_tables(runtime, "works"):
        values = related_rows(runtime, row, table)
        if values:
            related[table] = values
    return {
        "work": _work_summary(runtime, row),
        "related": related,
        "item_ids": work_item_ids(runtime, row),
        "formats": work_files(runtime, row),
    }
