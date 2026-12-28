"""
Leave tables in the database until something needs every row.

Opening a library of 100,000 books used to copy every table into memory: a minute, and
2.9 GB. Most work wants a few rows by ID, which the database finds as well as a copy does.
So a table starts deferred:

- a question about particular rows is answered by the database, and the last few thousand
  answers are kept;
- the first use of an attribute holding every row reaches ``__getattr__``, which reads the
  table. After that the table costs nothing extra to use.

Whatever is read, is read as it is then. The change log names rows changed since, so what
is kept can be dropped or read again. It may repeat changes which were already seen, which
does no harm.

Rows read inside a transaction which writes may never be committed, so they are forgotten
when it ends. A read-only one can hold a snapshot older than changes the cache has already
caught up with, where the database keeps several versions of a row; see ``ReadScope``.

Example:
    >>> cache.get_main_table("works").get_row_snapshot(7)["work_title"]  # doctest: +SKIP
    'Emma'
    >>> cache.get_main_table("works").rows_held  # doctest: +SKIP
    False
"""

from __future__ import annotations

from collections.abc import Callable, Collection, Iterable, Iterator, Sequence
from contextlib import closing, nullcontext
from enum import Enum
from itertools import batched
from typing import Any, Protocol

from LiuXin_alpha.databases.schema_readers import quote_identifier
from LiuXin_alpha.databases.transaction_participants import (
    owned_transaction_active,
    writing_transaction_active,
)

# How many answers about particular rows each table keeps.
KEEP_LIMIT = 20_000
# Asked for more rows than this together, a table reads them all: it is quicker.
FEW_ROWS = 10_000


class RowSource(Protocol):
    """
    Read deferred tables, and hear of each read so that it can be undone.

    Example:
        >>> source.read_all(table)  # doctest: +SKIP
    """

    def read_all(self, table: Any) -> None:
        """
        Read every row of a table, setting its row attributes.

        Example:
            >>> source.read_all(table)  # doctest: +SKIP


        :param table: The deferred table.
        :return: None.
        """
        ...

    def read_columns(self, table: Any, columns: Sequence[str]) -> list[Sequence[Any]]:
        """
        Read some whole columns of a table.

        Example:
            >>> source.read_columns(works, ["work_id", "work_title"])  # doctest: +SKIP


        :param table: The table.
        :param columns: Its columns to read.
        :return: The values of each column, in one order of rows for all of them.
        """
        ...

    def note_read(self, table: Any) -> None:
        """
        Hear that a table has read some rows, perhaps ones which will soon be wrong.

        Example:
            >>> source.note_read(table)  # doctest: +SKIP


        :param table: The table which read them.
        :return: None.
        """
        ...


class ReadOnFirstUse:
    """
    Give a table attributes which hold every row, and are read when first used.

    Example:
        >>> class Source:
        ...     def read_all(self, table):
        ...         table.rows = [1, 2]
        ...     def note_read(self, table):
        ...         pass
        >>> class Table(ReadOnFirstUse):
        ...     _ROW_STATE = ("rows",)
        >>> table = Table()
        >>> table.defer_rows(Source())
        >>> table.rows_deferred
        True
        >>> table.rows, table.rows_held
        ([1, 2], True)
    """

    _ROW_STATE: tuple[str, ...] = ()
    _loaded = False
    _row_source: RowSource | None = None

    @property
    def rows_held(self) -> bool:
        """
        Tell whether every row has been read, and is in memory.

        Example:
            >>> ReadOnFirstUse().rows_held
            False


        :return: False before the first use, and after the rows are let go.
        """
        return self._loaded and self._ROW_STATE[0] in vars(self)

    @property
    def rows_deferred(self) -> bool:
        """
        Tell whether the rows are still in the database, to be asked for as needed.

        Example:
            >>> ReadOnFirstUse().rows_deferred
            False


        :return: True between :meth:`defer_rows` and the first use of every row.
        """
        return self._loaded and self._ROW_STATE[0] not in vars(self)

    def defer_rows(self, source: RowSource) -> None:
        """
        Let go of the rows, and leave them in the database until they are all wanted.

        Example:
            >>> table.defer_rows(cache)  # doctest: +SKIP


        :param source: Reads this table when that happens.
        :return: None.
        """
        self._row_source = source
        self._loaded = True
        for name in self._ROW_STATE:
            vars(self).pop(name, None)
        self.forget_answers()
        self.forget_copies()

    def hold_rows(self) -> None:
        """
        Read every row now, if they aren't in memory.

        Example:
            >>> cache.get_main_table("works").hold_rows()  # doctest: +SKIP


        :return: None.
        """
        getattr(self, self._ROW_STATE[0])

    def forget_answers(self) -> None:
        """
        Forget what was read about particular rows.

        Example:
            >>> ReadOnFirstUse().forget_answers()


        :return: None.
        """

    def forget_copies(self) -> None:
        """
        Forget what was copied from every row for searches.

        Example:
            >>> ReadOnFirstUse().forget_copies()


        :return: None.
        """

    def __getattr__(self, name: str) -> Any:
        """
        Read every row when an attribute is missing because the rows are deferred.

        Example:
            >>> ReadOnFirstUse().rows
            Traceback (most recent call last):
            ...
            AttributeError: 'ReadOnFirstUse' object has no attribute 'rows'


        :param name: Attribute which this object doesn't have.
        :return: Its value once the rows are read.
        :raises AttributeError: If it isn't one of the deferred attributes.
        """
        source = self._row_source
        if name in type(self)._ROW_STATE and source is not None:
            source.read_all(self)
            if name in vars(self):
                return vars(self)[name]
        raise AttributeError(
            f"{type(self).__name__!r} object has no attribute {name!r}"
        )


def keep_answers[AnswerT](
    table: ReadOnFirstUse,
    kept: dict[int, AnswerT],
    wanted: Iterable[int],
    read: Callable[[Collection[int]], dict[int, AnswerT]],
) -> None:
    """
    Read the answers about some rows which aren't kept yet, all together.

    Example:
        >>> class Table(ReadOnFirstUse):
        ...     pass
        >>> kept = {1: "one"}
        >>> keep_answers(Table(), kept, [1, 2], lambda ids: {i: "new" for i in ids})
        >>> kept
        {1: 'one', 2: 'new'}


    :param table: The table asking.
    :param kept: Its answers so far, by row ID; changed in place.
    :param wanted: Row IDs to have answers for.
    :param read: Gives an answer for each ID it is passed, found or not.
    :return: None.
    """
    missing = [row_id for row_id in dict.fromkeys(wanted) if row_id not in kept]
    if not missing:
        return
    answers = read(missing)
    if len(kept) + len(answers) > KEEP_LIMIT:
        kept.clear()
    kept.update(answers)
    if table._row_source is not None:
        table._row_source.note_read(table)


class ReadScope(Enum):
    """
    Say what a read made now would see, and so how long it stays right.

    Example:
        >>> read_scope(object()) is ReadScope.COMMITTED
        True
    """

    COMMITTED = "the latest committed rows"
    UNCOMMITTED = "this transaction's own rows, which may be undone"
    SNAPSHOT = "rows as they were when this read-only transaction began"


def read_scope(database: Any) -> ReadScope:
    """
    Tell what a read made now on this thread would see.

    SQLite with its usual rollback journal lets nobody commit while a read-only
    transaction is open, so such a read sees the latest rows. PostgreSQL, and SQLite with
    a write-ahead log, keep the older version for it.

    Example:
        >>> read_scope(object())
        <ReadScope.COMMITTED: 'the latest committed rows'>


    :param database: The attached database.
    :return: The scope of its open transaction, or COMMITTED without one.
    """
    macros = getattr(database, "macros", None)
    if macros is None or not owned_transaction_active(macros):
        return ReadScope.COMMITTED
    if writing_transaction_active(macros):
        return ReadScope.UNCOMMITTED
    if hasattr(database.driver, "schema"):
        return ReadScope.SNAPSHOT
    mode = macros._macro_connection().execute("PRAGMA journal_mode").fetchone()
    if mode is not None and str(mode[0]).lower() == "wal":
        return ReadScope.SNAPSHOT
    return ReadScope.COMMITTED


def every_value(
    database: Any, table: str, columns: Sequence[str], *, committed: bool
) -> list[Sequence[Any]]:
    """
    Read some whole columns of a table.

    Example:
        >>> ids, titles = every_value(  # doctest: +SKIP
        ...     db, "works", ["work_id", "work_title"], committed=False
        ... )


    :param database: The attached database.
    :param table: Table to read.
    :param columns: Its columns, which must come from its own schema.
    :param committed: Read the latest committed rows on another connection, whatever
        transaction is open on this thread; otherwise read what it sees.
    :return: The values of each column, in one order of rows for all of them.
    """
    driver, macros = database.driver, database.macros
    chosen = ", ".join(quote_identifier(name) for name in columns)
    sql = f"SELECT {chosen} FROM {macros._macro_table_sql(table)}"
    connection = (
        closing(driver.get_connection())
        if committed
        else nullcontext(macros._macro_connection())
    )
    with connection as conn, closing(conn.execute(sql)) as cursor:
        rows = [tuple(row) for row in cursor]
    return list(driver._converted_columns(table=table, headings=columns, rows=rows))


def known_rows(
    database: Any,
    table: str,
    columns: Sequence[str],
    column: str,
    values: Collection[Any],
    *,
    id_column: str,
) -> Iterator[dict[str, Any]]:
    """
    Read the rows holding some values in one column, in ID order for each value.

    The names must come from the cache's own schema, so nothing is looked up to check them.
    On PostgreSQL that check takes eighty times as long as the read.

    Example:
        >>> known_rows(db, "works", ("work_id", "work_title"), "work_id", [7], id_column="work_id")  # doctest: +SKIP


    :param database: The attached database.
    :param table: Table to read.
    :param columns: Its columns.
    :param column: Column to match.
    :param values: Values to find; None finds rows with no value.
    :param id_column: Column giving the order.
    :return: One dictionary for each row, converted as other reads are.
    """
    driver, macros = database.driver, database.macros
    chosen = ", ".join(quote_identifier(name) for name in columns)
    name = quote_identifier(column)
    source = f"SELECT {chosen} FROM {macros._macro_table_sql(table)} WHERE {name}"
    order = f" ORDER BY {quote_identifier(id_column)}"
    for chunk in batched(values, 500):
        some = tuple(value for value in chunk if value is not None)
        conditions = [f"IN ({', '.join('?' for _ in some)})"] if some else []
        if len(some) < len(chunk):
            conditions.append("IS NULL")
        for condition in conditions:
            cursor = macros._macro_connection().execute(
                f"{source} {condition}{order}", some if condition != "IS NULL" else ()
            )
            with closing(cursor):
                rows = [tuple(row) for row in cursor]
            for row in rows:
                yield driver._row_to_dict(table=table, headings=columns, row=row)


def can_defer(database: Any) -> bool:
    """
    Tell whether a database can answer for particular rows and links.

    Example:
        >>> can_defer(object())
        False


    :param database: The attached database, or a stand-in for one.
    :return: True for a database with the portable SQL macros.
    """
    macros = getattr(database, "macros", None)
    return callable(getattr(macros, "_macro_connection", None))


__all__ = [
    "FEW_ROWS",
    "KEEP_LIMIT",
    "ReadOnFirstUse",
    "RowSource",
    "ReadScope",
    "can_defer",
    "every_value",
    "keep_answers",
    "known_rows",
    "read_scope",
]
