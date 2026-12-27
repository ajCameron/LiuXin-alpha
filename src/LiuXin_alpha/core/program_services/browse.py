"""
Project Works and their categories for Core clients.

Category source selection, counts and entity pages are owned here for every
surface. Failed or incomplete category reads propagate. The database picks each
page; a read source which it does not back is read whole, within the row budget. Outer Core dispatch supplies wire encoding; this
module does not render a UI or start a transport server. Request shapes are
declared by the ``browse`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.execution_bounds import bounded_values
from LiuXin_alpha.core.payloads import boolean, integer_value
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.program_services.browse_pages import (
    Browse,
    BrowsePage,
    flatten,
    read_page,
    work_counts,
)
from LiuXin_alpha.core.program_services.browse_rows import (
    all_rows,
    category_related_rows,
    get_row,
    interlinked_tables,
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
    """
    Count without materializing rows, retaining structured cache capability errors.

    Row 0, which stands for "none" in some tables, is not an entity to browse.
    """
    source = runtime.services.read_source
    if not callable(getattr(source, "query_cache", None)):
        total = int(source.get_record_count(table))
    else:
        result = rows_query(
            runtime, CoreQuery("rows.query", {"table": table, "limit": 0})
        )
        _require_complete_category_read(result, table)
        total = int(result["total_count"])
    none = get_row(runtime, table, 0) if total else None
    is_there = none is not None and none.get(table_id_column(runtime, table)) == 0
    return total - is_there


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
    propagate instead of silently changing the selected family. Each person and
    organization is also an Agent, so the Agents alone are the authors.
    """
    available = table_names(runtime)
    selected = [table for table in _CATEGORY_TABLES[category] if table in available]
    if category == "tags" and selected == ["tags", "labels"]:
        return ["tags" if _category_count(runtime, "tags") > 0 else "labels"]
    if category == "authors" and "agents" in selected:
        return ["agents"]
    return selected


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
        return (
            related[table]
            if table in related
            else related_rows(runtime, row, table, source_table="works")
        )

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
            else category_related_rows(runtime, "works", int(work_id), table)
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

    Sources without grouped traversal retain their own scalar reads.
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
    Page Works or category entities, each entity with its number of Works.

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
        recent = category == "newest" or sort == "recent"
        page = _works_page(
            runtime,
            Browse(
                "id" if recent else "text",
                descending=ascending if recent else not ascending,
                limit=limit,
                offset=offset,
                text=text,
            ),
        )
        records = _work_summaries(runtime, page.rows)
    else:
        page = _entity_page(
            runtime,
            category,
            Browse(
                "links" if sort == "popularity" else "text",
                descending=not ascending,
                limit=limit,
                offset=offset,
                text=text,
            ),
        )
        records = page.rows
    return {
        "category": category,
        "records": records,
        "total_count": page.total,
        "limit": limit,
        "offset": offset,
        "complete": offset + len(records) >= page.total,
    }


def _works_page(runtime: CoreRuntime, browse: Browse) -> BrowsePage:
    """
    Read a page of Works, from whole tables where the read source has no pages.

    Example:
        >>> page = _works_page(runtime, Browse("text", False, 50, 0))  # doctest: +SKIP


    :param runtime: Runtime whose read source is browsed.
    :param browse: Order, filters and page bounds.
    :return: Work rows on the page and the total before paging.
    """
    page = read_page(runtime, "works", browse)
    if page is not None:
        return page
    if browse.linked is None:
        rows = all_rows(runtime, "works")
    else:
        table, owner = browse.linked
        rows = category_related_rows(runtime, table, owner, "works")
    if browse.text:
        rows = [
            row
            for row in rows
            if browse.text
            in (
                flatten(row)
                if browse.every_column
                else primary_text("works", row).casefold()
            )
        ]
    if browse.order == "id":
        rows.sort(
            key=lambda row: int(row.get("work_id") or 0), reverse=browse.descending
        )
    else:
        rows.sort(
            key=lambda row: primary_text("works", row).casefold(),
            reverse=browse.descending,
        )
    return BrowsePage(rows[browse.offset : browse.offset + browse.limit], len(rows))


def _entity_page(runtime: CoreRuntime, category: str, browse: Browse) -> BrowsePage:
    """
    Read a page of authors, tags or series with the number of Works of each.

    Example:
        >>> page = _entity_page(runtime, "tags", Browse("text", False, 50, 0))  # doctest: +SKIP


    :param runtime: Runtime whose read source is browsed.
    :param category: Category of entities.
    :param browse: Order, text filter and page bounds.
    :return: Projected category entries on the page and the total before paging.
    """
    tables = _category_tables(runtime, category)
    if len(tables) == 1:
        page = read_page(runtime, tables[0], browse)
        if page is not None:
            return BrowsePage(
                _entity_records(runtime, category, tables[0], page.rows), page.total
            )
    records = [
        record
        for table in tables
        for record in _entity_records(
            runtime, category, table, _entity_rows(runtime, table)
        )
    ]
    if browse.text:
        records = [row for row in records if browse.text in row["label"].casefold()]
    records.sort(
        key=lambda row: (
            row["work_count"] if browse.order == "links" else 0,
            row["label"].casefold(),
        ),
        reverse=browse.descending,
    )
    return BrowsePage(
        records[browse.offset : browse.offset + browse.limit], len(records)
    )


def _entity_rows(runtime: CoreRuntime, table: str) -> list[dict[str, Any]]:
    """
    Read a whole category table through bounded queries, within the row budget.

    Example:
        >>> rows = _entity_rows(runtime, "tags")  # doctest: +SKIP


    :param runtime: Runtime whose read source answers the queries.
    :param table: Category table.
    :return: Every row except the one which stands for "none".
    :raises CoreDispatchError: The source could not answer, or the table is too large.
    """

    def read() -> Iterator[dict[str, Any]]:
        offset = 0
        while True:
            result = rows_query(
                runtime, CoreQuery("rows.query", {"table": table, "offset": offset})
            )
            _require_complete_category_read(result, table)
            found = result["records"]
            offset += len(found)
            yield from (record["values"] for record in found)
            if not found or offset >= result.get("total_count", offset):
                return

    id_column = table_id_column(runtime, table)
    return [row for row in bounded_values(read()) if row.get(id_column) != 0]


def _entity_records(
    runtime: CoreRuntime,
    category: str,
    table: str,
    rows: Sequence[dict[str, Any]],
) -> list[dict[str, Any]]:
    """
    Project category rows as clients see them, each with its number of Works.

    Example:
        >>> records = _entity_records(runtime, "tags", "tags", rows)  # doctest: +SKIP


    :param runtime: Runtime whose read source counts the Works.
    :param category: Category of entities.
    :param table: Table which holds the rows.
    :param rows: Rows to project.
    :return: Category entries in the same order.
    """
    id_column = table_id_column(runtime, table)
    ids = [int(row[id_column]) for row in rows]
    counts = work_counts(runtime, table, ids)
    if counts is None:
        reader: Callable[..., Mapping[int, int]] | None = getattr(
            runtime.services.read_source, "get_interlinked_counts_bulk", None
        )
        counts = (
            dict(reader(table, ids, "works"))
            if callable(reader) and "works" in table_names(runtime)
            else {
                row_id: len(category_related_rows(runtime, table, row_id, "works"))
                for row_id in ids
            }
        )
    return [
        {
            "category": category,
            "table": table,
            "id": row_id,
            "label": primary_text(table, row),
            "work_count": counts[row_id],
            "record": row,
        }
        for row_id, row in zip(ids, rows, strict=True)
    ]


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
    The database picks the page, so its cost does not grow with the library; only a
    text search reads every matching candidate.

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
    linked = None
    found = True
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
        found = table is not None
        linked = (str(table), category_id)
    elif category not in {"all", "newest"}:
        raise CoreDispatchError(f"Unknown browse category `{category}`.")
    page = BrowsePage([], 0)
    if found:
        page = _works_page(
            runtime,
            Browse(
                "id" if sort == "recent" else "text",
                descending=not ascending,
                limit=limit,
                offset=offset,
                text=text,
                every_column=True,
                linked=linked,
            ),
        )
    visible = _work_summaries(runtime, page.rows)
    return {
        "records": visible,
        "total_count": page.total,
        "limit": limit,
        "offset": offset,
        "complete": offset + len(visible) >= page.total,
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
    for table in interlinked_tables(runtime, "works"):
        values = related_rows(runtime, row, table, source_table="works")
        if values:
            related[table] = values
    return {
        "work": _work_summary(runtime, row),
        "related": related,
        "item_ids": work_item_ids(runtime, row),
        "formats": work_files(runtime, row),
    }
