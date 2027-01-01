"""Read one page of a large table in the order that a person browses it.

The database orders and counts, so that showing 50 titles does not read the other
100,000. SQLite orders text by the search key whose index the catalogue already has;
PostgreSQL sorts the lower-cased text. Identity 0 stands for "none" in several tables,
and is never on a page.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, cast

from LiuXin_alpha.databases.schema_readers import quote_identifier
from LiuXin_alpha.databases.search_functions import (
    TEXT_KEY_FUNCTION,
    server_text_order,
)

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.api.database.driver_types import SQLConnection
    from LiuXin_alpha_plugins.api.database.schema import StorageLinkSpec
    from LiuXin_alpha.databases.database_driver_plugins.SQL.macros.portable_macros_mixin import (
        SQLPortableMacrosMixin,
    )

PageOrder = Literal["text", "id", "links"]


@dataclass(frozen=True, slots=True)
class OrderedPage:
    """Hold the row IDs of one page, and how many rows there are in all."""

    ids: tuple[int, ...]
    total: int


@dataclass(frozen=True, slots=True)
class PageRequest:
    """
    Say which rows of one table to page through, and in what order.

    ``linked`` limits the rows to those linked from one other row. ``counted`` is the
    relation whose links order ``"links"`` counts. ``matches`` decides on a row by its
    ``read`` columns; rows are then read one by one, but never held.

    Example:
        ``PageRequest("works", "work_title", limit=50, offset=100)``
    """

    table: str
    text_column: str
    order: PageOrder = "text"
    descending: bool = False
    limit: int = 100
    offset: int = 0
    linked: tuple[StorageLinkSpec, int] | None = None
    counted: StorageLinkSpec | None = None
    read: tuple[str, ...] = ()
    matches: Callable[[Sequence[Any]], bool] | None = None


def _snapshot(
    macros: SQLPortableMacrosMixin,
) -> AbstractContextManager[SQLConnection]:
    """
    Read in the caller's transaction, or else in a snapshot of our own.

    Example:
        ``with _snapshot(db.macros) as connection: ...``


    :param macros: Macros of the open database.
    :return: A context giving the connection to read on.
    """
    active = macros.current_transaction_connection()
    if active is None:
        return macros.read_transaction()
    return nullcontext(cast("SQLConnection", active))


def read_ordered_page(
    macros: SQLPortableMacrosMixin, request: PageRequest
) -> OrderedPage:
    """
    Read one page of row IDs and the number of rows, from one consistent snapshot.

    Rows with the same text are in ID order, reversed with the rest when descending.

    Example:
        ``read_ordered_page(db.macros, PageRequest("works", "work_title")).ids``


    :param macros: Macros of the open database.
    :param request: Table, order, filters and page bounds.
    :return: IDs on the page and the total before paging.
    """
    source = _Source(macros, request)
    with _snapshot(macros) as connection:
        if request.matches is not None:
            return source.matching(connection)
        total = source.count(connection)
        if not request.limit or request.offset >= total:
            return OrderedPage((), total)
        rows = _fetch(
            connection,
            f"{source.select()} LIMIT ? OFFSET ?",
            (*source.values, request.limit, request.offset),
        )
        return OrderedPage(tuple(int(row[0]) for row in rows), total)


def count_linked(
    macros: SQLPortableMacrosMixin, link: StorageLinkSpec, ids: Sequence[int]
) -> dict[int, int]:
    """
    Count the different rows to which each of a page's rows is linked.

    Example:
        ``count_linked(db.macros, tags_to_works, [3, 4])`` returns ``{3: 120, 4: 0}``


    :param macros: Macros of the open database.
    :param link: Relation from the page's table to the rows which are counted.
    :param ids: Row IDs of one page.
    :return: A count for every requested ID.
    """
    counts = dict.fromkeys(ids, 0)
    if not counts:
        return counts
    owner = quote_identifier(link.primary_link_col)
    marks = ", ".join("?" for _ in counts)
    with _snapshot(macros) as connection:
        for row in _fetch(
            connection,
            f"SELECT {owner}, COUNT(DISTINCT {quote_identifier(link.secondary_link_col)}) "
            f"FROM {macros._macro_table_sql(link.link_table)} "
            f"WHERE {owner} IN ({marks}) GROUP BY {owner}",
            tuple(counts),
        ):
            counts[int(row[0])] = int(row[1])
    return counts


def _fetch(
    connection: SQLConnection, sql: str, values: Sequence[Any]
) -> list[tuple[Any, ...]]:
    """Run one bounded query and close its cursor."""
    cursor = connection.execute(sql, tuple(values))
    try:
        return [tuple(row) for row in cursor]
    finally:
        cursor.close()


class _Source:
    """Build the SQL of one request from names which the schema has."""

    def __init__(self, macros: SQLPortableMacrosMixin, request: PageRequest) -> None:
        self._request = request
        table = macros._physical_table(request.table)
        macros._validate_columns(table, (request.text_column, *request.read))
        self._id = quote_identifier(macros._row_id_column(table, None))
        self._from = macros._macro_table_sql(table)
        self._where = f"{self._id} <> 0"
        self.values: tuple[Any, ...] = ()
        if request.linked is not None:
            link, owner = request.linked
            self._where += (
                f" AND {self._id} IN (SELECT {quote_identifier(link.secondary_link_col)} "
                f"FROM {macros._macro_table_sql(link.link_table)} "
                f"WHERE {quote_identifier(link.primary_link_col)} = ?)"
            )
            self.values = (owner,)
        self._keys = (*self._order(macros), self._id)

    def _order(self, macros: SQLPortableMacrosMixin) -> tuple[str, ...]:
        """Return what comes before the ID in the order."""
        request = self._request
        if request.order == "id":
            return ()
        column = quote_identifier(request.text_column)
        text = (
            f"{TEXT_KEY_FUNCTION}({column})"
            if macros.supports_normalized_search()
            else server_text_order(column)
        )
        if request.order == "text":
            return (text,)
        if request.counted is None:
            raise ValueError("Ordering by links needs the relation to count")
        link = request.counted
        self._from += (
            f" LEFT JOIN (SELECT {quote_identifier(link.primary_link_col)} AS page_owner, "
            f"COUNT(DISTINCT {quote_identifier(link.secondary_link_col)}) AS page_links "
            f"FROM {macros._macro_table_sql(link.link_table)} GROUP BY 1) AS page_counts "
            f"ON page_owner = {self._id}"
        )
        return ("COALESCE(page_links, 0)", text)

    def select(self, columns: Sequence[str] = ()) -> str:
        """Return the ordered query for IDs, and any columns after them."""
        chosen = ", ".join((self._id, *(quote_identifier(name) for name in columns)))
        way = " DESC" if self._request.descending else ""
        order = ", ".join(f"{key}{way}" for key in self._keys)
        return f"SELECT {chosen} FROM {self._from} WHERE {self._where} ORDER BY {order}"

    def count(self, connection: SQLConnection) -> int:
        """Count the rows before paging."""
        rows = _fetch(
            connection,
            f"SELECT COUNT(*) FROM {self._from} WHERE {self._where}",
            self.values,
        )
        return int(rows[0][0])

    def matching(self, connection: SQLConnection) -> OrderedPage:
        """Test each row in order, keeping only the IDs on the page."""
        request = self._request
        assert request.matches is not None
        found: list[int] = []
        total = 0
        cursor = connection.execute(self.select(request.read), self.values)
        try:
            for row in cursor:
                values = tuple(row)
                if request.matches(values[1:]):
                    if request.offset <= total < request.offset + request.limit:
                        found.append(int(values[0]))
                    total += 1
        finally:
            cursor.close()
        return OrderedPage(tuple(found), total)
