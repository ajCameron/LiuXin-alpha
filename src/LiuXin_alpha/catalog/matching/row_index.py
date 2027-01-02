"""
Find a matcher's candidate rows through an in-memory index instead of reading every row.

The matchers used to read and compare every row of a table for each candidate, so
an ingest got slower with every book the catalogue held. A :class:`RowIndex`
maps each row to the keys a matcher compares on: normalised names for exact
matchers, and character trigrams for the Work matcher's approximate titles. A
lookup returns the IDs that could match; the matcher then re-reads those rows
and applies its own rules to them, unchanged. The index only narrows which rows
are compared, so it never makes a match the full scan would not.

Keys are exact: a row whose key differs from the query's cannot match. The
trigram filter is exact too. A title scoring at least the threshold under
``SequenceMatcher.ratio`` is within a bounded number of insertions and deletions
of the query, so it shares a computable number of padded trigrams with it.

Counting how many of the query's trigrams each title shares (one numpy
``bincount`` over the query trigrams' postings) leaves only titles with enough
shared trigrams to reach the threshold; only those are scored with the ratio.

The index stays current through the catalogue change log
(:mod:`LiuXin_alpha.databases.change_log`), which records every committed insert,
update and delete, including other processes' writes. Before each lookup outside
a transaction, the index re-reads the rows the log names since its last look.
Inside a write transaction it cannot read the log safely (the log would include
the transaction's own entries, whose IDs SQLite reuses after a rollback), so it
only adds rows with IDs above the highest it holds, and reads those again at the
next catch-up in case they were rolled back. Changes to older rows are picked up at the next lookup or :func:`refresh_indexes` call outside a
transaction; meanwhile the re-read of candidate rows keeps every result true.

Indexes of an SQLite catalogue are shared by every Catalog the process opens on
that file, so they are built once per process and then only caught up. The file's device and inode are part of the key, so a
replaced catalogue gets new indexes. A lock serialises use across threads.

Building an index for a million rows takes a while. A caller which holds up others can
build it in short slices: see :func:`building_in_slices`.

Without a change log, or for repositories that do not expose the database
operations needed (test doubles), :func:`candidate_rows` returns None and the
matcher reads every row as before.
"""

from __future__ import annotations

import dataclasses
import math
import os
import threading
import time
from array import array
from collections import OrderedDict
from collections.abc import (
    Callable,
    Collection,
    Hashable,
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import contextmanager, nullcontext
from contextvars import ContextVar
from difflib import SequenceMatcher
from typing import Any, cast

from ..api.common import RowMapping
from .policy import normalise_match_text

# Above this many pending log entries, rebuilding is cheaper than catching up.
CATCH_UP_LIMIT = 50_000
PAGE_SIZE = 5_000
# Rows to read at a time when building in slices: a few milliseconds' work.
SLICE_ROWS = 500
# Rebuild trigram postings once removed or replaced rows leave this share stale.
STALE_SHARE = 0.25
# Catalogues whose indexes a process keeps between Catalog instances.
SHARED_DATABASES = 4
# Least time between background catch-ups (refresh_indexes) of one index.
BACKGROUND_INTERVAL_S = 2.0
_PAD_START = "\x01\x01"
_PAD_END = "\x02\x02"

# When to stop building, in a caller which builds in slices.
_slice_ends: ContextVar[float | None] = ContextVar("index_slice_ends", default=None)

RowKeys = Callable[[RowMapping], Iterable[Hashable]]
RowTexts = Callable[[RowMapping], Iterable[object]]


class IndexUnavailable(RuntimeError):
    """
    The index cannot serve this lookup; the caller reads every row instead.

    Example:
        >>> isinstance(IndexUnavailable("no log"), RuntimeError)
        True
    """


class IndexBuilding(Exception):
    """
    The index isn't ready yet, and the caller's time for building it is over: ask again.

    Example:
        >>> isinstance(IndexBuilding("works"), IndexUnavailable)
        False
    """


@contextmanager
def building_in_slices(until: float) -> Iterator[None]:
    """
    Build indexes only until a moment, and then raise :class:`IndexBuilding`.

    The next lookup goes on where this one stopped. Every lookup reads at least one page,
    so repeating it always ends.

    Example:
        >>> with building_in_slices(time.monotonic() + 0.05):  # doctest: +SKIP
        ...     catalog.works.match(candidate)


    :param until: The moment, by ``time.monotonic``.
    :return: Context for the lookups.
    """
    token = _slice_ends.set(until)
    try:
        yield
    finally:
        _slice_ends.reset(token)


def trigram_tokens(text: str) -> list[str]:
    """
    Split normalised text into padded trigrams, numbering repeats so a multiset becomes a set.

    Example:
        >>> trigram_tokens("aa")
        ['\\x01\\x01a', '\\x01aa', 'aa\\x02', 'a\\x02\\x02']
        >>> trigram_tokens("aaaa")[2:4]
        ['aaa', 'aaa\\x001']


    :param text: Text already normalised with ``normalise_match_text``.
    :return: ``len(text) + 2`` tokens.
    """
    padded = _PAD_START + text + _PAD_END
    seen: dict[str, int] = {}
    tokens = []
    for start in range(len(padded) - 2):
        gram = padded[start : start + 3]
        count = seen.get(gram, 0)
        seen[gram] = count + 1
        tokens.append(gram if count == 0 else f"{gram}\x00{count}")
    return tokens


def required_shared_trigrams(query_length: int, threshold: float) -> int:
    """
    Return the fewest padded trigrams any text scoring at least ``threshold`` shares with the query.

    ``SequenceMatcher.ratio`` is ``2M / T`` with ``M`` at most the longest common
    subsequence and ``T`` the two lengths' sum, so a qualifying text is at most
    ``floor(T * (1 - threshold))`` insertions and deletions away. Each edit
    destroys at most three padded trigrams of the longer text, which has
    ``length + 2`` of them. The bound is taken over every length the ratio's own
    length bound allows, and rounded so it never overstates.

    Example:
        >>> required_shared_trigrams(12, 0.88)
        6
        >>> required_shared_trigrams(1, 0.88)
        3


    :param query_length: Length of the normalised query.
    :param threshold: Similarity cutoff in (0, 1].
    :return: A positive count for thresholds of 0.8 and above; zero or less means no filter applies.
    """
    lowest: int | None = None
    longest = int(query_length * (2 - threshold) / threshold) + 2
    for length in range(1, longest + 1):
        total = query_length + length
        if 2 * min(query_length, length) + 1e-9 < threshold * total:
            continue
        edits = math.floor(total * (1 - threshold) + 1e-6)
        shared = max(query_length, length) + 2 - 3 * edits
        lowest = shared if lowest is None else min(lowest, shared)
    return 0 if lowest is None else lowest


def similar_enough(query: str, text: str, threshold: float) -> bool:
    """
    Decide whether ``text_similarity`` would score two normalised texts at least ``threshold``.

    Equal texts score one. Otherwise the cheap upper bounds are tried before the
    full ratio, in the order ``text_similarity`` compares them.

    Example:
        >>> similar_enough("frankenstein", "frankenstien", 0.88)
        True
        >>> similar_enough("frankenstein", "dracula", 0.88)
        False


    :param query: Normalised query text.
    :param text: Normalised stored text.
    :param threshold: Similarity cutoff.
    :return: Whether the pair is exact or reaches the cutoff.
    """
    if not query or not text:
        return False
    if query == text:
        return True
    if 2 * min(len(query), len(text)) < threshold * (len(query) + len(text)):
        return False
    matcher = SequenceMatcher(None, query, text)
    return (
        matcher.real_quick_ratio() >= threshold
        and matcher.quick_ratio() >= threshold
        and matcher.ratio() >= threshold
    )


class RowIndex:
    """
    Keys or normalised texts for one table's rows, kept current from the change log.

    Give ``keys`` for exact lookups, or ``texts`` for approximate text lookups
    (exact normalised equality plus trigram candidates). Rows are read through
    the database macros of the repository passed to each call, so one index can
    serve several Catalog instances on the same catalogue; lookups return IDs
    only. Hold ``lock`` around a refresh and the lookups that rely on it.

    Example:
        >>> index = RowIndex(texts=lambda row: [row["work_title"]])  # doctest: +SKIP
        >>> index.refresh(catalog.works)  # doctest: +SKIP
        >>> index.similar_ids("Frankenstein", 0.88)  # doctest: +SKIP
        {12}

    :ivar lock: Reentrant lock serialising use across threads.
    """

    def __init__(
        self,
        *,
        keys: RowKeys | None = None,
        texts: RowTexts | None = None,
        columns: Collection[str] | None = None,
    ) -> None:
        """
        Keep the function deriving each row's keys or texts.

        Example:
            >>> RowIndex(keys=lambda row: ()).ready
            False


        :param keys: Hashable keys per row, for exact lookups.
        :param texts: Text values per row, for approximate lookups; normalised here.
        :param columns: The columns that ``keys`` or ``texts`` reads, if it needs so few;
            by default whole rows are read.
        :return: None.
        :raises ValueError: Unless exactly one of ``keys`` and ``texts`` is given.
        """
        if (keys is None) == (texts is None):
            raise ValueError("Give exactly one of keys and texts")
        self.lock = threading.RLock()
        self.repository: Any = None
        self._row_keys = keys
        self._row_texts = texts
        self._columns = columns
        self.ready = False
        self._cursor: Any = None
        self._caught_up_at = 0.0
        self._max_id = 0
        # Rows read inside transactions which may yet have been rolled back.
        self._unsettled: set[int] = set()
        self._keys_by_id: dict[int, tuple[Hashable, ...]] = {}
        self._ids_by_key: dict[Hashable, set[int]] = {}
        self._postings: dict[str, array[int]] = {}
        self._posted = 0
        self._stale = 0
        # A copy being built in slices, and the last row it has read.
        self._partial: RowIndex | None = None
        self._read_to: int | None = None

    # Reading rows -----------------------------------------------------------------

    def _macros(self) -> Any:
        """
        Return the database macros the index reads through.

        Example:
            >>> RowIndex(keys=lambda row: ())._macros()
            Traceback (most recent call last):
            ...
            LiuXin_alpha.catalog.matching.row_index.IndexUnavailable: repository has no database macros


        :return: The repository's ``db.macros``.
        :raises IndexUnavailable: If a needed operation is missing.
        """
        macros = getattr(getattr(self.repository, "db", None), "macros", None)
        for name in (
            "get_rows_page",
            "get_rows_by_ids",
            "read_transaction",
            "current_transaction_connection",
        ):
            if not callable(getattr(macros, name, None)):
                raise IndexUnavailable("repository has no database macros")
        return macros

    def _in_transaction(self) -> bool:
        """
        Report whether this thread has a catalogue transaction open.

        Example:
            >>> index._in_transaction()  # doctest: +SKIP
            False


        :return: True inside a write or read transaction.
        """
        return self._macros().current_transaction_connection() is not None

    def _schema(self) -> str | None:
        """
        Name the PostgreSQL schema holding the change log, or None for SQLite.

        Example:
            >>> index._schema() is None  # doctest: +SKIP
            True


        :return: The driver's schema, or None.
        """
        driver = getattr(getattr(self.repository, "db", None), "driver", None)
        schema = getattr(driver, "schema", None)
        return schema if isinstance(schema, str) and schema else None

    def _mapping(self, row: Mapping[str, Any]) -> RowMapping:
        """
        Convert a stored row as the repository does for its own reads.

        Example:
            >>> index._mapping({"work_id": 1})  # doctest: +SKIP
            {'work_id': 1}


        :param row: Row from the macros.
        :return: The repository's mapping of it.
        """
        convert = getattr(self.repository, "_as_mapping", None)
        if callable(convert):
            return cast(RowMapping, convert(row))
        return dict(row)

    def rows(self, repository: Any, ids: Iterable[int]) -> tuple[RowMapping, ...]:
        """
        Re-read rows by ID through the caller's repository, in ascending ID order, skipping missing ones.

        Example:
            >>> index.rows(catalog.works, [5, 2])  # doctest: +SKIP
            ({'work_id': 2, ...}, {'work_id': 5, ...})


        :param repository: The caller's repository for this table.
        :param ids: Row IDs.
        :return: Current rows, as ``_all_rows`` would give them.
        """
        self.repository = repository
        wanted = sorted(set(ids))
        if not wanted:
            return ()
        found = self._macros().get_rows_by_ids(self.repository.table_name, wanted)
        return tuple(self._mapping(found[row_id]) for row_id in wanted if row_id in found)

    # Keeping current ----------------------------------------------------------------

    def refresh(self, repository: Any) -> None:
        """
        Bring the index up to date before a lookup, reading through the caller's repository.

        Outside a transaction this applies the change log (building the index
        first if needed); inside one it only adds rows above the highest ID seen.

        Example:
            >>> index.refresh(catalog.works)  # doctest: +SKIP


        :param repository: The caller's repository for this table.
        :return: None.
        :raises IndexUnavailable: If the catalogue has no usable change log.
        """
        self.repository = repository
        if self._in_transaction():
            if not self.ready:
                self._build(with_cursor=False)
            else:
                self._add_new_rows()
            return
        if self._unbuilt():
            self._build(with_cursor=True)
        elif not self._log_unchanged():
            from LiuXin_alpha.databases import change_log

            try:
                self._apply_log(change_log)
            except change_log.ChangeLogUnavailable:
                self._build(with_cursor=True)
        self._caught_up_at = time.monotonic()

    def _log_unchanged(self) -> bool:
        """
        Check cheaply whether the SQLite change log has grown since the cursor.

        Opening a read snapshot costs more than most lookups, so when the log's
        highest entry is still the cursor's, nothing has changed and the index is
        current. PostgreSQL cursors are transaction horizons, so this never
        answers yes there, and the full catch-up runs.

        Example:
            >>> index._log_unchanged()  # doctest: +SKIP
            True


        :return: True only when the log certainly holds nothing new.
        """
        from LiuXin_alpha.databases import change_log

        if self._schema() is not None or self._unsettled:
            return False
        extrema = getattr(self._macros(), "get_column_extrema", None)
        if not callable(extrema):
            return False
        try:
            bounds = cast(tuple[Any, Any], extrema(change_log.LOG_TABLE, change_log.CHANGE_ID))
            latest = bounds[1]
        except Exception:  # Any doubt means the full catch-up runs.
            return False
        return int(latest or 0) == int(self._cursor.position)

    def _build(self, *, with_cursor: bool) -> None:
        """
        Read every row, taking the log cursor first when outside a transaction.

        With a cursor, the rows are read in short pages rather than one snapshot, which in a
        Core job would keep everyone else waiting. What changes meanwhile is in the log after
        the cursor, and is applied at the end.

        Example:
            >>> index._build(with_cursor=True)  # doctest: +SKIP


        :param with_cursor: Whether to record a change-log cursor (only safe outside a transaction).
        :return: None.
        :raises IndexUnavailable: If the log is absent or does not cover the table.
        """
        from LiuXin_alpha.databases import change_log

        macros = self._macros()
        self._clear()
        if with_cursor:
            try:
                self._take_cursor()
                self._read_all(macros)
                self._apply_log(change_log)
            except change_log.ChangeLogUnavailable as exc:
                raise IndexUnavailable(str(exc)) from exc
        else:
            self._cursor = None
            self._read_all(macros)
        self.ready = True

    def _take_cursor(self) -> None:
        """
        Note where the change log stands, before reading the rows.

        Example:
            >>> index._take_cursor()  # doctest: +SKIP


        :return: None.
        :raises IndexUnavailable: If the log does not cover the table.
        :raises ChangeLogUnavailable: If there is no log.
        """
        from LiuXin_alpha.databases import change_log

        table, schema = self.repository.table_name, self._schema()
        with self._macros().read_transaction() as connection:
            if table not in change_log.covered_tables(connection, schema=schema):
                raise IndexUnavailable(f"change log does not cover {table}")
            self._cursor = change_log.current_cursor(connection, schema=schema)

    def _unbuilt(self) -> bool:
        """Tell whether every row must be read before a lookup outside a transaction."""
        return not self.ready or self._cursor is None

    def built_apart(self, repository: Any) -> RowIndex:
        """
        Build a separate copy of this index, so that nobody waits for this one meanwhile.

        Example:
            >>> fresh = index.built_apart(catalog.works)  # doctest: +SKIP


        :param repository: The caller's repository for this table, outside a transaction.
        :return: A ready index with the same derivation.
        :raises IndexUnavailable: If the catalogue has no usable change log.
        """
        fresh = RowIndex(
            keys=self._row_keys, texts=self._row_texts, columns=self._columns
        )
        fresh.refresh(repository)
        return fresh

    def built_by(self, until: float, repository: Any) -> RowIndex:
        """
        Go on building a separate copy, and give it once it is complete.

        Hold ``lock``: unlike :meth:`built_apart`, calls share the copy.

        Example:
            >>> fresh = index.built_by(time.monotonic() + 0.05, catalog.works)  # doctest: +SKIP


        :param until: When to stop, by ``time.monotonic``. One page is always read.
        :param repository: The caller's repository for this table, outside a transaction.
        :return: A ready index with the same derivation.
        :raises IndexBuilding: If there is more to read.
        :raises IndexUnavailable: If the catalogue has no usable change log.
        """
        from LiuXin_alpha.databases import change_log

        fresh = self._partial
        if fresh is None:
            fresh = RowIndex(
                keys=self._row_keys, texts=self._row_texts, columns=self._columns
            )
            fresh.repository = repository
            try:
                fresh._take_cursor()
            except change_log.ChangeLogUnavailable as exc:
                raise IndexUnavailable(str(exc)) from exc
            self._partial = fresh
        fresh.repository = repository
        macros = fresh._macros()
        while not fresh._read_page(macros, limit=SLICE_ROWS):
            if time.monotonic() >= until:
                raise IndexBuilding(repository.table_name)
        self._partial = None
        try:
            fresh._apply_log(change_log)
        except change_log.ChangeLogUnavailable as exc:
            # Too much has changed since the copy was begun. The next call begins another.
            raise IndexBuilding(str(exc)) from exc
        fresh.ready = True
        return fresh

    def adopt(self, fresh: RowIndex) -> None:
        """
        Take over what a separate copy has read, unless this index was built meanwhile.

        Example:
            >>> index.adopt(fresh)  # doctest: +SKIP


        :param fresh: Index from :meth:`built_apart`; not used again.
        :return: None.
        """
        if not self._unbuilt():
            return
        self._cursor, self._max_id = fresh._cursor, fresh._max_id
        self._unsettled = fresh._unsettled
        self._keys_by_id, self._ids_by_key = fresh._keys_by_id, fresh._ids_by_key
        self._postings = fresh._postings
        self._posted, self._stale = fresh._posted, fresh._stale
        self.ready = fresh.ready

    def _read_all(self, macros: Any) -> None:
        """
        Index every row, page by page in ID order.

        Example:
            >>> index._read_all(macros)  # doctest: +SKIP


        :param macros: Database macros.
        :return: None.
        """
        self._read_to = None
        while not self._read_page(macros):
            pass

    def _read_page(self, macros: Any, *, limit: int | None = None) -> bool:
        """
        Index the next page of rows.

        Example:
            >>> index._read_page(macros)  # doctest: +SKIP
            True


        :param macros: Database macros.
        :param limit: Most rows to read; None for the usual number.
        :return: True if they were the last.
        """
        rows, complete = self._page(macros, self._read_to, limit=limit)
        for row in rows:
            self._read_to = self._put(self._mapping(row))
        return complete or not rows

    def _page(
        self, macros: Any, after: int | None, *, limit: int | None = None
    ) -> tuple[Sequence[Mapping[str, Any]], bool]:
        """
        Read the next page of rows, with only the columns the index needs.

        Example:
            >>> rows, complete = index._page(macros, None)  # doctest: +SKIP


        :param macros: Database macros.
        :param after: Read rows with IDs above this; None starts at the first.
        :param limit: Most rows to read; None for the usual number.
        :return: The rows, and whether they are the last.
        """
        options: dict[str, Any] = {}
        if self._columns is not None:
            known = set(self.repository.columns)
            options["columns"] = (
                self.repository.id_column,
                *(name for name in self._columns if name in known),
            )
        return cast(
            tuple[Sequence[Mapping[str, Any]], bool],
            macros.get_rows_page(
                self.repository.table_name,
                limit=PAGE_SIZE if limit is None else limit,
                after_id=after,
                **options,
            ),
        )

    def _add_new_rows(self) -> None:
        """
        Index rows with IDs above the highest seen, a harmless read inside a transaction.

        Example:
            >>> index._add_new_rows()  # doctest: +SKIP


        :return: None.
        """
        macros = self._macros()
        while True:
            rows, complete = self._page(macros, self._max_id)
            for row in rows:
                added = self._put(self._mapping(row))
                if added is not None:
                    self._unsettled.add(added)
            if complete or not rows:
                return

    def _apply_log(self, change_log: Any) -> None:
        """
        Re-read the rows the change log names since the cursor.

        The log is read in one snapshot, and the rows after it. Reading them looks up the
        schema on another connection, which must not happen while a snapshot is open: a
        writer waiting for the snapshot to end would block it, and both would give up. A
        row may be newer than the log read here, and is then read again next time.

        Example:
            >>> index._apply_log(change_log)  # doctest: +SKIP


        :param change_log: The change-log module.
        :return: None.
        :raises ChangeLogUnavailable: If the log cannot bring the index up to date.
        """
        macros = self._macros()
        table = self.repository.table_name
        schema = self._schema()
        with macros.read_transaction() as connection:
            if table not in change_log.covered_tables(connection, schema=schema):
                raise change_log.ChangeLogUnavailable(f"log no longer covers {table}")
            entries, after = change_log.read_changes(
                connection, self._cursor, schema=schema, limit=CATCH_UP_LIMIT
            )
            changed = set(self._unsettled)
            for entry in entries:
                if entry.table != table:
                    continue
                if entry.row_id is None:
                    raise change_log.ChangeLogUnavailable(f"{table} changed as a whole")
                changed.add(entry.row_id)
        if changed:
            found = macros.get_rows_by_ids(table, sorted(changed))
            for row_id in sorted(changed):
                if row_id in found:
                    self._put(self._mapping(found[row_id]))
                else:
                    self._drop(row_id)
        if self._max_id not in self._keys_by_id:
            # SQLite gives a deleted newest row's ID to the next one, which is then new.
            self._max_id = max(self._keys_by_id, default=0)
        self._unsettled.clear()
        self._cursor = after

    # Storing keys -------------------------------------------------------------------

    def _clear(self) -> None:
        """
        Forget every indexed row.

        Example:
            >>> index._clear()  # doctest: +SKIP


        :return: None.
        """
        self.ready = False
        self._cursor = None
        self._partial = None
        self._max_id = 0
        self._unsettled.clear()
        self._keys_by_id.clear()
        self._ids_by_key.clear()
        self._postings.clear()
        self._posted = 0
        self._stale = 0

    def _derive(self, row: RowMapping) -> tuple[Hashable, ...]:
        """
        Derive a row's keys, or its distinct non-empty normalised texts.

        Example:
            >>> RowIndex(texts=lambda row: [row["t"], "  "])._derive({"t": "A & B"})
            ('a and b',)


        :param row: Current row.
        :return: Keys or texts, deduplicated in order.
        :raises IndexUnavailable: If a key cannot be hashed.
        """
        if self._row_keys is not None:
            values: Iterable[Hashable] = self._row_keys(row)
        else:
            assert self._row_texts is not None
            values = (normalise_match_text(value) for value in self._row_texts(row))
        out: dict[Hashable, None] = {}
        try:
            for value in values:
                if value == "":
                    continue
                out[value] = None
        except TypeError as exc:
            raise IndexUnavailable(f"unhashable match key: {exc}") from exc
        return tuple(out)

    def _put(self, row: RowMapping) -> int | None:
        """
        Index one row, replacing whatever was indexed for its ID.

        Example:
            >>> index._put({"work_id": 3, "work_title": "Emma"})  # doctest: +SKIP
            3


        :param row: Current row.
        :return: The row's ID, or None when it has no integer ID.
        """
        row_id = row.get(self.repository.id_column)
        if not isinstance(row_id, int) or isinstance(row_id, bool):
            return None
        keys = self._derive(row)
        if self._keys_by_id.get(row_id) != keys:
            self._drop(row_id)
            self._keys_by_id[row_id] = keys
            for key in keys:
                self._ids_by_key.setdefault(key, set()).add(row_id)
            if self._row_texts is not None:
                for text in keys:
                    assert isinstance(text, str)
                    self._post(row_id, text)
        self._max_id = max(self._max_id, row_id)
        return row_id

    def _post(self, row_id: int, text: str) -> None:
        """
        List a row under each trigram of one of its texts.

        Example:
            >>> index = RowIndex(texts=lambda row: ())
            >>> index._post(5, "ab")
            >>> len(index._postings), index._posted
            (4, 4)


        :param row_id: Row holding the text.
        :param text: Normalised text.
        :return: None.
        """
        postings, tokens = self._postings, trigram_tokens(text)
        for token in tokens:
            posting = postings.get(token)
            if posting is None:
                posting = postings[token] = array("q")
            posting.append(row_id)
        self._posted += len(tokens)

    def _drop(self, row_id: int) -> None:
        """
        Forget one row's keys; its trigram postings are left stale until compaction.

        Example:
            >>> index._drop(3)  # doctest: +SKIP


        :param row_id: Row ID.
        :return: None.
        """
        keys = self._keys_by_id.pop(row_id, None)
        if not keys:
            return
        for key in keys:
            ids = self._ids_by_key.get(key)
            if ids is not None:
                ids.discard(row_id)
                if not ids:
                    del self._ids_by_key[key]
            if self._row_texts is not None:
                assert isinstance(key, str)
                self._stale += len(key) + 2
        if self._posted and self._stale > STALE_SHARE * self._posted:
            self._compact()

    def _compact(self) -> None:
        """
        Rebuild trigram postings from the current texts, dropping stale entries.

        Example:
            >>> index._compact()  # doctest: +SKIP


        :return: None.
        """
        self._postings.clear()
        self._posted = 0
        self._stale = 0
        for row_id in sorted(self._keys_by_id):
            for text in self._keys_by_id[row_id]:
                assert isinstance(text, str)
                self._post(row_id, text)

    # Lookups ------------------------------------------------------------------------

    def ids_for(self, keys: Iterable[Hashable]) -> set[int]:
        """
        Return the IDs of rows having any of the keys.

        Example:
            >>> index.ids_for(["mary shelley"])  # doctest: +SKIP
            {4}


        :param keys: Query keys, derived as the row keys are.
        :return: Matching row IDs.
        :raises IndexUnavailable: If a key cannot be hashed.
        """
        found: set[int] = set()
        try:
            for key in keys:
                found |= self._ids_by_key.get(key, set())
        except TypeError as exc:
            raise IndexUnavailable(f"unhashable match key: {exc}") from exc
        return found

    def _sharing(self, tokens: list[str], need: int) -> list[int]:
        """
        Return the IDs whose postings hold at least ``need`` of the query's trigram tokens.

        A qualifying title shares at least ``need`` tokens with the query, so its
        ID appears in at least that many of the query tokens' postings. Counting
        over every query token is done with numpy, as one concatenation and one
        ``bincount``. An ID with several titles, or stale postings left by a
        changed row, can only count higher, so nothing that qualifies is left out.

        Example:
            >>> index._sharing(trigram_tokens("emma"), 3)  # doctest: +SKIP
            [4]


        :param tokens: The query's trigram tokens.
        :param need: Fewest shared tokens a qualifying title has.
        :return: Candidate IDs in ascending order.
        """
        import numpy

        postings = [self._postings[token] for token in tokens if token in self._postings]
        if len(postings) < need:
            return []
        hits = numpy.concatenate(
            [numpy.frombuffer(posting, dtype=numpy.int64) for posting in postings]
        )
        counts = numpy.bincount(hits)
        return [int(row_id) for row_id in numpy.flatnonzero(counts >= need)]

    def similar_ids(self, value: object, threshold: float) -> set[int]:
        """
        Return the IDs of rows with a text equal to, or at least ``threshold`` similar to, the value.

        Example:
            >>> index.similar_ids("Frankenstien", 0.88)  # doctest: +SKIP
            {12}


        :param value: Query text; normalised here as ``text_similarity`` does.
        :param threshold: Similarity cutoff (the matcher's approximate threshold).
        :return: IDs of rows that ``text_similarity`` scores 1.0 or at least ``threshold``.
        """
        query = normalise_match_text(value)
        if not query:
            return set()
        found = set(self._ids_by_key.get(query, set()))
        need = required_shared_trigrams(len(query), threshold)
        candidates: Iterable[int] = (
            self._keys_by_id if need <= 0 else self._sharing(trigram_tokens(query), need)
        )
        for row_id in candidates:
            if row_id in found:
                continue
            texts = self._keys_by_id.get(row_id, ())
            if any(similar_enough(query, str(text), threshold) for text in texts):
                found.add(row_id)
        return found


_SHARED: OrderedDict[tuple[Any, ...], dict[tuple[str, str], RowIndex]] = OrderedDict()
_SHARED_LOCK = threading.Lock()


def _database_key(repository: Any) -> tuple[Any, ...] | None:
    """
    Identify an SQLite catalogue file, so Catalogs opened on it can share indexes.

    Example:
        >>> _database_key(object()) is None
        True


    :param repository: Catalog repository.
    :return: Real path, device and inode, or None when there is no such file (or not SQLite).
    """
    driver = getattr(getattr(repository, "db", None), "driver", None)
    if getattr(driver, "schema", None):
        return None
    path = getattr(driver, "database_path", None)
    if not isinstance(path, str) or not path:
        return None
    try:
        status = os.stat(path)
    except OSError:
        return None
    return (os.path.realpath(path), status.st_dev, status.st_ino)


def _indexes(repository: Any) -> dict[tuple[str, str], RowIndex]:
    """
    Return the indexes kept for a repository's catalogue, keyed by table and index name.

    Example:
        >>> _indexes(object())
        Traceback (most recent call last):
        ...
        LiuXin_alpha.catalog.matching.row_index.IndexUnavailable: repository cannot hold an index


    :param repository: Catalog repository.
    :return: The shared indexes of its SQLite file, or the repository's own.
    :raises IndexUnavailable: If neither can be kept.
    """
    key = _database_key(repository)
    if key is None:
        try:
            return repository.__dict__.setdefault("_row_indexes", {})
        except AttributeError as exc:
            raise IndexUnavailable("repository cannot hold an index") from exc
    with _SHARED_LOCK:
        indexes = _SHARED.get(key)
        if indexes is None:
            indexes = _SHARED[key] = {}
            while len(_SHARED) > SHARED_DATABASES:
                _SHARED.popitem(last=False)
        _SHARED.move_to_end(key)
        return indexes


def index_for(repository: Any, name: str, **derive: Any) -> RowIndex:
    """
    Return the index called ``name`` for the repository's table, creating it on first use.

    An index lives as long as its catalogue stays open in the process (shared
    by every Catalog on the same SQLite file), so it is built once and then kept
    current, rather than rebuilt for each lookup or each job.

    Example:
        >>> index_for(catalog.agents, "agent-names", keys=agent_keys)  # doctest: +SKIP


    :param repository: Catalog repository.
    :param name: Index name, one per derivation.
    :param derive: ``keys=`` or ``texts=``, and ``columns=``, for :class:`RowIndex`.
    :return: The index.
    :raises IndexUnavailable: If no index can be kept.
    """
    table = getattr(repository, "table_name", None)
    if not isinstance(table, str):
        raise IndexUnavailable("repository has no table")
    indexes = _indexes(repository)
    with _SHARED_LOCK:
        index = indexes.get((table, name))
        if index is None:
            index = indexes[(table, name)] = RowIndex(**derive)
    return index


@contextmanager
def _current(index: RowIndex, repository: Any) -> Iterator[RowIndex]:
    """
    Lend an index brought up to date, taking locks in the order that Core commands do.

    In a Core job, a transaction waits for Core's lock. A Core command holds that lock
    already when it wants an index. So a caller which may need a transaction takes the
    database's lock first, and never waits for it while holding the index. The first build
    holds neither.

    Example:
        >>> with _current(index, catalog.works) as current:  # doctest: +SKIP
        ...     current.ids_for(["ada"])


    :param index: The shared index.
    :param repository: The caller's repository for its table.
    :return: Context lending the index, locked and current.
    :raises IndexUnavailable: If the index can't be kept.
    :raises IndexBuilding: If it isn't ready, in a caller which builds in slices.
    """
    until = _slice_ends.get()
    with index.lock:
        index.repository = repository
        unbuilt = index._unbuilt()
        if index._in_transaction() or (not unbuilt and index._log_unchanged()):
            index.refresh(repository)
            yield index
            return
    fresh = index.built_apart(repository) if unbuilt and until is None else None
    lock = getattr(repository.db, "lock", None)
    with lock if callable(getattr(lock, "acquire", None)) else nullcontext():
        with index.lock:
            if until is not None and index._unbuilt():
                fresh = index.built_by(until, repository)
            if fresh is not None:
                index.adopt(fresh)
            index.refresh(repository)
            yield index


def candidate_rows(
    repository: Any,
    name: str,
    lookup: Callable[[RowIndex], set[int]],
    **derive: Any,
) -> tuple[RowMapping, ...] | None:
    """
    Return the current rows a lookup names, or None when the caller should read every row.

    Example:
        >>> rows = candidate_rows(
        ...     catalog.agents, "agent-names", lambda index: index.ids_for(["ada"]), keys=agent_keys,
        ... )  # doctest: +SKIP


    :param repository: Catalog repository.
    :param name: Index name.
    :param lookup: Function from the refreshed index to candidate IDs.
    :param derive: ``keys=`` or ``texts=``, and ``columns=``, for a new index.
    :return: Candidate rows in ascending ID order, or None if no index can be used.
    """
    try:
        with _current(index_for(repository, name, **derive), repository) as index:
            return index.rows(repository, lookup(index))
    except IndexUnavailable:
        return None


def catalog_repositories(catalog: Any) -> tuple[Any, ...]:
    """
    List a Catalog's repositories, for :func:`refresh_indexes`.

    Example:
        >>> from types import SimpleNamespace
        >>> catalog_repositories(SimpleNamespace(repositories=SimpleNamespace(works="w")))
        ('w',)
        >>> catalog_repositories(object())
        ()


    :param catalog: Catalog, or anything without repositories.
    :return: The repository objects it holds.
    """
    group = getattr(catalog, "repositories", None)
    if dataclasses.is_dataclass(group) and not isinstance(group, type):
        return tuple(getattr(group, item.name) for item in dataclasses.fields(group))
    try:
        return tuple(vars(group).values())
    except TypeError:
        return ()


def refresh_indexes(
    repositories: Iterable[Any], *, at_most_every: float = BACKGROUND_INTERVAL_S
) -> None:
    """
    Apply the change log to the built indexes of these repositories, outside a transaction.

    A long run of lookups inside write transactions (an ingest applying books)
    calls this between transactions, so updates and deletes elsewhere reach the
    indexes within a few seconds. Each catch-up opens a read snapshot, so an
    index caught up less than ``at_most_every`` seconds ago is left alone; its
    lookups still add new rows, and candidates are always re-read.

    Example:
        >>> refresh_indexes([catalog.works, catalog.agents])  # doctest: +SKIP


    :param repositories: Catalog repositories.
    :param at_most_every: Least seconds between catch-ups of one index; 0 always catches up.
    :return: None.
    """
    for repository in repositories:
        table = getattr(repository, "table_name", None)
        try:
            indexes = _indexes(repository)
        except IndexUnavailable:
            continue
        for (indexed_table, _), index in tuple(indexes.items()):
            if indexed_table != table or not index.ready:
                continue
            if time.monotonic() - index._caught_up_at < at_most_every:
                continue
            try:
                with _current(index, repository):
                    pass
            except IndexUnavailable:
                with index.lock:
                    index._clear()


__all__ = [
    "CATCH_UP_LIMIT",
    "IndexBuilding",
    "IndexUnavailable",
    "RowIndex",
    "building_in_slices",
    "candidate_rows",
    "catalog_repositories",
    "index_for",
    "refresh_indexes",
    "required_shared_trigrams",
    "similar_enough",
    "trigram_tokens",
]
