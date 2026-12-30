"""
Read pages of Works, authors, tags and series, and find text, in a catalogue of any size.

The database picks the page; its rows then come from the configured read source, as any
other read does. A read source which is not backed by the catalogue has no pages, and
the browse handlers read its whole tables, within the row budget.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.catalog.retrieval.hydration import (
    CacheMetadataReadSource,
    DatabaseMetadataReadSource,
)
from LiuXin_alpha.core.program_services.browse_rows import label_columns, row_mapping
from LiuXin_alpha.databases.ordered_pages import (
    OrderedPage,
    PageOrder,
    PageRequest,
    count_linked,
    read_ordered_page,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


@dataclass(frozen=True, slots=True)
class Browse:
    """
    Say what one browse request shows.

    ``text`` is already case-folded. It is looked for in the row's label, or with
    ``every_column`` in all of its values. ``linked`` names a table and row whose links
    limit the result.
    """

    order: PageOrder
    descending: bool
    limit: int
    offset: int
    text: str = ""
    every_column: bool = False
    linked: tuple[str, int] | None = None


@dataclass(frozen=True, slots=True)
class BrowsePage:
    """Hold the rows on one page, and how many there are in all."""

    rows: list[dict[str, Any]]
    total: int


def flatten(value: object) -> str:
    """
    Join a nested value's text, case-folded, for finding text anywhere in it.

    Example:
        >>> flatten({"a": "Dune", "b": [1, None]})
        'dune 1 '


    :param value: A scalar, mapping or sequence.
    :return: Its values' text, separated by spaces.
    """
    if value is None:
        return ""
    if isinstance(value, Mapping):
        return " ".join(flatten(item) for item in value.values())
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return " ".join(flatten(item) for item in value)
    return str(value).casefold()


def _catalogue(source: object) -> Any | None:
    """Return the database behind a read source, if pages may be read from it."""
    if isinstance(source, CacheMetadataReadSource):
        if not source.allow_database_fallback:
            return None
    elif not isinstance(source, DatabaseMetadataReadSource):
        return None
    database = source.database
    macros = getattr(database, "macros", None)
    return database if callable(getattr(macros, "read_transaction", None)) else None


def _matcher(text: str) -> Callable[[Sequence[Any]], bool] | None:
    """Return a test for rows which contain the text, or None to take every row."""
    return (lambda values: text in flatten(values)) if text else None


def read_page(runtime: CoreRuntime, table: str, browse: Browse) -> BrowsePage | None:
    """
    Read one page of a table's rows, in the order they are browsed.

    Example:
        >>> page = read_page(runtime, "works", Browse("text", False, 50, 0))  # doctest: +SKIP


    :param runtime: Runtime whose read source supplies the rows.
    :param table: Physical table to browse.
    :param browse: Order, filters and page bounds.
    :return: The page, or None if this read source or table has no pages.
    """
    database = _catalogue(runtime.services.read_source)
    if database is None:
        return None
    wrapper = database.driver_wrapper
    headings = set(database.get_column_headings(table))
    label = next((name for name in label_columns(table) if name in headings), None)
    if label is None or wrapper.get_relation_type(table) != "table":
        return None
    linked = None
    if browse.linked is not None:
        source_table, owner = browse.linked
        if not wrapper.get_link_table_name(source_table, table):
            return BrowsePage([], 0)
        linked = (wrapper.get_link_spec(source_table, table), owner)
    counted = None
    if browse.order == "links":
        if not wrapper.get_link_table_name(table, "works"):
            return None
        counted = wrapper.get_link_spec(table, "works")
    page: OrderedPage = read_ordered_page(
        database.macros,
        PageRequest(
            table,
            label,
            order=browse.order,
            descending=browse.descending,
            limit=browse.limit,
            offset=browse.offset,
            linked=linked,
            counted=counted,
            read=tuple(sorted(headings)) if browse.every_column else (label,),
            matches=_matcher(browse.text),
        ),
    )
    return BrowsePage(_rows(runtime, database, table, page.ids), page.total)


def find_text(
    runtime: CoreRuntime, table: str, text: str, *, limit: int, offset: int
) -> BrowsePage | None:
    """
    Find the rows of a table which have some text in any of their columns, by ID.

    Rows are looked at one by one and never held, so a table may have any size.

    Example:
        >>> find_text(runtime, "tags", "gothic", limit=50, offset=0).total  # doctest: +SKIP
        3


    :param runtime: Runtime whose read source supplies the rows.
    :param table: Table to look through.
    :param text: What to look for, already case-folded.
    :param limit: Rows wanted; 0 only counts them.
    :param offset: Matching rows to leave out before those.
    :return: The page, or None if this read source or relation has no pages.
    """
    database = _catalogue(runtime.read_source)
    if database is None:
        return None
    if database.driver_wrapper.get_relation_type(table) != "table":
        return None
    page = read_ordered_page(
        database.macros,
        PageRequest(
            table,
            database.driver_wrapper.get_id_column(table),
            order="id",
            limit=limit,
            offset=offset,
            read=tuple(database.get_column_headings(table)),
            matches=_matcher(text),
        ),
    )
    return BrowsePage(_rows(runtime, database, table, page.ids), page.total)


def _rows(
    runtime: CoreRuntime, database: Any, table: str, ids: Sequence[int]
) -> list[dict[str, Any]]:
    """Read a page's rows from the read source, or the database where it has none."""
    source = runtime.services.read_source
    found: dict[int, dict[str, Any]] = {}
    if isinstance(source, CacheMetadataReadSource):
        for row_id in ids:
            row = source.get_row_from_id(table, row_id)
            if row is not None:
                found[row_id] = row_mapping(row)
    # A cache may not hold a row which another process has only just added.
    missing = [row_id for row_id in ids if row_id not in found]
    if missing:
        for row_id, values in database.macros.get_rows_by_ids(table, missing).items():
            found[int(row_id)] = dict(values)
    return [found[row_id] for row_id in ids if row_id in found]


def work_counts(
    runtime: CoreRuntime, table: str, ids: Sequence[int]
) -> dict[int, int] | None:
    """
    Count the Works to which each row on a page is linked.

    Example:
        >>> counts = work_counts(runtime, "tags", [3, 4])  # doctest: +SKIP


    :param runtime: Runtime whose read source is browsed.
    :param table: Table of authors, tags or series.
    :param ids: Row IDs on the page.
    :return: Counts by row ID, or None if this read source has no pages.
    """
    database = _catalogue(runtime.services.read_source)
    if database is None:
        return None
    wrapper = database.driver_wrapper
    if not wrapper.get_link_table_name(table, "works"):
        return dict.fromkeys(ids, 0)
    return count_linked(database.macros, wrapper.get_link_spec(table, "works"), ids)
