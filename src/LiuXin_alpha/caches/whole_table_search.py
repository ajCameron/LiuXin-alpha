"""
Search a whole table from its matches back to the rows which lead to them.

``PredicateEvaluator`` starts from each candidate row and follows its links to every
author, tag, comment and identifier. That suits a few candidates, but for a library of
100,000 Works it visits millions of links to find a handful of texts.

Here each table's text is tested once, and only the links of the rows which matched are
followed, backwards. The result is the same. Where it might not be, because the storage
keeps no such rows or some link leads nowhere, there is no result, and the caller uses
``PredicateEvaluator``.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from typing import Any, Protocol, cast, runtime_checkable

from LiuXin_alpha_plugins.api.database.macro_types import LINK_TYPE_UNSET
from LiuXin_alpha_plugins.api.database.query_types import (
    BooleanMatch,
    ComparisonMatch,
    ForeignMatch,
    IdentifierMatch,
    LinkedMatch,
    RowPredicate,
    TextMatch,
    ValueMatch,
)

from LiuXin_alpha.caches.predicates import compare
from LiuXin_alpha.caches.query_contracts import PredicateReadEngine
from LiuXin_alpha.databases.search_functions import (
    identifier_key,
    normalized_identifier_key,
    text_key,
)

Row = Mapping[str, Any]


class StoredLink(Protocol):
    """
    One cached link, seen from the table where a search starts.

    Example:
        ``link.src_id`` is the Work and ``link.row_dict`` holds the link's own columns.
    """

    src_id: int
    row_dict: Row


@runtime_checkable
class WholeTable(Protocol):
    """
    A cached table whose rows can be read in place.

    Example:
        A snapshot cache offers its rows; a view which loads rows on demand does not.
    """

    def stored_rows(self) -> Mapping[int, Row] | None:
        """
        Return every row by ID, which callers must not change.

        :return: Live rows, or None when they are not all in memory.
        """
        ...


@runtime_checkable
class ReversibleLinks(Protocol):
    """
    A cached relation whose links can be found from their destination.

    Example:
        ``links.stored_links_to()[tag_id]`` lists the links which lead to one Tag.
    """

    def stored_links_to(self) -> Mapping[int, Sequence[StoredLink]]:
        """
        Return every link by destination ID, which callers must not change.

        :return: Live links by destination.
        """
        ...


class _CannotSearchBackwards(Exception):
    """The storage or the predicate needs the search from each candidate."""


def text_test(term: str, *, exact: bool) -> Callable[[Any], bool]:
    """
    Return a test which agrees with ``text_key``, but seldom has to compute it.

    Plain ASCII text needs no Unicode normalization. Its key is then its lower case with
    the spaces tidied, which cannot matter to a term without any.

    Example:
        >>> [text_test("dune", exact=False)(value) for value in ("DUNE II", None, 7)]
        [True, False, False]


    :param term: Normalized text to look for.
    :param exact: Whether the whole key must equal the term.
    :return: Function of one stored value.
    """

    def by_key(value: Any) -> bool:
        key = text_key(value)
        return key is not None and (key == term if exact else term in key)

    words = term.split()
    if exact or not words:
        return by_key
    one_word = words == [term]
    first = words[0]

    def contains(value: Any) -> bool:
        if type(value) is not str or not value.isascii():
            return by_key(value)
        if one_word:
            return term in value.lower()
        return first in value.lower() and by_key(value)

    return contains


class WholeTableSearch:
    """
    Evaluate one query over whole tables, reading each table's text only once.

    Example:
        ``WholeTableSearch(engine).matching("works", predicate)``
    """

    def __init__(self, engine: PredicateReadEngine) -> None:
        """
        Bind the engine and start without any results.

        :param engine: Engine whose storage is searched.
        """
        self._engine = engine
        self._rows: dict[str, Mapping[int, Row]] = {}
        self._links: dict[tuple[str, str], Mapping[int, Sequence[StoredLink]]] = {}
        self._found: list[tuple[str, RowPredicate, set[int]]] = []

    def matching(self, table: str, predicate: RowPredicate) -> set[int] | None:
        """
        Find every row of a table which matches, or None if this cannot be done here.

        Example:
            A result of ``{3, 9}`` holds the IDs of the two matching Works.


        :param table: Table to search.
        :param predicate: Validated predicate over it.
        :return: A new set of row IDs, or None to evaluate each candidate instead.
        """
        try:
            self._check(table, predicate)
            return set(self._all(table, predicate))
        except _CannotSearchBackwards:
            return None

    def _stored(self, table: str) -> Mapping[int, Row]:
        """Return a table's rows, or give up if they are not all in memory."""
        rows = self._rows.get(table)
        if rows is None:
            cached = self._engine._table(table)
            found = cached.stored_rows() if isinstance(cached, WholeTable) else None
            if found is None:
                raise _CannotSearchBackwards
            rows = self._rows[table] = found
        return rows

    def _links_to(self, node: LinkedMatch) -> Mapping[int, Sequence[StoredLink]]:
        """Return a relation's links by destination, or give up if it has no such index."""
        spec = node.link_spec
        key = (spec.primary_table, spec.secondary_table)
        links = self._links.get(key)
        if links is None:
            cached = self._engine.storage.get_link_table(*key)
            if not isinstance(cached, ReversibleLinks):
                raise _CannotSearchBackwards
            links = self._links[key] = cached.stored_links_to()
            if not links.keys() <= self._stored(spec.secondary_table).keys():
                raise _CannotSearchBackwards  # Some link leads nowhere.
        return links

    def _column(self, table: str, column: str) -> Iterator[tuple[int, Any]]:
        """Read one physical column of a table, without its null values."""
        for row_id, row in self._stored(table).items():
            value = row.get(column)
            if value is not None:
                yield row_id, value

    def _check(self, table: str, node: RowPredicate) -> None:
        """
        Give up unless every reference which this predicate follows leads somewhere.

        The search from each candidate reports a dangling reference which it meets. To
        meet the same ones takes the same walk, so it is left to do so.
        """
        columns = set(self._engine._table(table).column_headings)
        self._stored(table)
        if isinstance(node, BooleanMatch):
            for child in node.operands:
                self._check(table, child)
        elif isinstance(node, LinkedMatch):
            self._links_to(node)
            self._check(node.link_spec.secondary_table, node.predicate)
        elif isinstance(node, ForeignMatch):
            self._check(node.table, node.predicate)
            remote_columns = self._engine._table(node.table).column_headings
            if (
                node.local_column not in columns
                or node.remote_column not in remote_columns
            ):
                raise _CannotSearchBackwards
            if node.require_target:
                known = {
                    value for _, value in self._column(node.table, node.remote_column)
                }
                if any(
                    v not in known for _, v in self._column(table, node.local_column)
                ):
                    raise _CannotSearchBackwards
        else:
            used: Iterable[str]
            if isinstance(node, TextMatch):
                used = node.columns
            elif isinstance(node, IdentifierMatch):
                used = (node.scheme_column, node.value_column)
            elif isinstance(node, (ValueMatch, ComparisonMatch)):
                used = (node.column,)
            else:  # Counts may be of related values, and providers choose for themselves.
                raise _CannotSearchBackwards
            if not columns.issuperset(used):
                raise _CannotSearchBackwards

    def _all(self, table: str, node: RowPredicate) -> set[int]:
        """Find every match in a table, once for all places which ask the same."""
        for known_table, known, found in self._found:
            if known_table == table and known == node:
                return found
        found = self._among(table, node, None)
        self._found.append((table, node, found))
        return found

    def _among(self, table: str, node: RowPredicate, ids: set[int] | None) -> set[int]:
        """Find the matches among some rows of a table, or among all for None."""
        if isinstance(node, BooleanMatch):
            return self._boolean(table, node, ids)
        if isinstance(node, LinkedMatch):
            return self._keep(table, self._linked(node), ids)
        if isinstance(node, ForeignMatch):
            return self._keep(table, self._foreign(table, node), ids)
        rows = self._stored(table)
        chosen: Iterable[tuple[int, Row]] = (
            rows.items() if ids is None else ((row_id, rows[row_id]) for row_id in ids)
        )
        test = _row_test(node)
        return {row_id for row_id, row in chosen if test(row)}

    def _keep(self, table: str, found: set[int], ids: set[int] | None) -> set[int]:
        """Drop IDs which are not among the candidates, or have no row at all."""
        return found & (self._stored(table).keys() if ids is None else ids)

    def _boolean(
        self, table: str, node: BooleanMatch, ids: set[int] | None
    ) -> set[int]:
        """Combine the operands, narrowing the candidates for each next one of AND."""
        if node.operator == "or":
            found: set[int] = set()
            for child in node.operands:
                found |= self._among(table, child, ids)
            return found
        everything = set(self._stored(table)) if ids is None else ids
        if node.operator == "not":
            return everything - self._among(table, node.operands[0], ids)
        for child in node.operands:
            ids = self._among(table, child, ids)
        return everything if ids is None else ids

    def _linked(self, node: LinkedMatch) -> set[int]:
        """Follow links back from the matches in the related table."""
        links = self._links_to(node)
        kind, type_column = node.link_type, node.link_spec.type_link_col
        targets = self._all(node.link_spec.secondary_table, node.predicate)
        return {
            link.src_id
            for target in targets & links.keys()
            for link in links[target]
            if kind is LINK_TYPE_UNSET
            or (link.row_dict.get(type_column) if type_column is not None else None)
            == kind
        }

    def _foreign(self, table: str, node: ForeignMatch) -> set[int]:
        """Find the rows whose value refers to a match in the other table."""
        others = self._stored(node.table)
        wanted = {
            others[row_id].get(node.remote_column)
            for row_id in self._all(node.table, node.predicate)
        }
        wanted.discard(None)
        if not wanted:
            return set()
        if node.local_column == self._engine._table(table).id_column:
            return cast(set[int], wanted)
        return {
            row_id
            for row_id, value in self._column(table, node.local_column)
            if value in wanted
        }


def _row_test(node: RowPredicate) -> Callable[[Row], bool]:
    """Return the test of one row's own values which a leaf predicate asks for."""
    if isinstance(node, TextMatch):
        columns, test = node.columns, text_test(node.term, exact=node.exact)

        def has_text(row: Row) -> bool:
            for column in columns:
                value = row.get(column)
                if value is not None and value != "" and test(value):
                    return True
            return False

        return has_text
    if isinstance(node, IdentifierMatch):
        scheme, value_column = node.scheme_column, node.value_column
        key = normalized_identifier_key(node.normalized_scheme, node.normalized_value)
        return lambda row: identifier_key(row.get(scheme), row.get(value_column)) == key
    leaf = cast(ValueMatch | ComparisonMatch, node)
    column, expected = leaf.column, leaf.value
    operator = leaf.operator if isinstance(leaf, ComparisonMatch) else "eq"
    return lambda row: compare(row.get(column), operator, expected)


__all__ = ["ReversibleLinks", "WholeTable", "WholeTableSearch", "text_test"]
