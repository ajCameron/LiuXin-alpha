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

from collections.abc import Callable, Collection, Iterable, Mapping, Sequence, Set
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

# A column's values by row ID, without empty ones.
Column = Mapping[int, Any]


@runtime_checkable
class WholeTable(Protocol):
    """
    A cached table which can give whole columns.

    Example:
        A snapshot cache gives them; a view which loads rows on demand does not.
    """

    id_column: str

    def search_columns(self, columns: Collection[str]) -> Mapping[str, Column] | None:
        """
        Return at least these columns, which callers must not change.

        :param columns: Physical columns of the table.
        :return: Each column by name, or None when they can't be read all at once.
        """
        ...


@runtime_checkable
class ReversibleLinks(Protocol):
    """
    A cached relation whose links can be found from their destination.

    Example:
        ``links.links_back()[tag_id]`` lists the links which lead to one Tag.
    """

    def links_back(self) -> Mapping[int, Sequence[tuple[int, int, Any]]]:
        """
        Return every link by destination ID, which callers must not change.

        :return: Each link's source ID, destination ID and type.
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
        self._links: dict[
            tuple[str, str], Mapping[int, Sequence[tuple[int, int, Any]]]
        ] = {}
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

    def _columns(self, table: str, *columns: str) -> list[Column]:
        """Give a table's columns, or give up if it can't give whole ones."""
        cached = self._engine._table(table)
        found = (
            cached.search_columns(columns) if isinstance(cached, WholeTable) else None
        )
        if found is None:
            raise _CannotSearchBackwards
        return [found[column] for column in columns]

    def _ids(self, table: str) -> Set[int]:
        """Give the ID of every row of a table."""
        return self._columns(table, str(self._engine._table(table).id_column))[0].keys()

    def _links_to(
        self, node: LinkedMatch
    ) -> Mapping[int, Sequence[tuple[int, int, Any]]]:
        """Return a relation's links by destination, or give up if it has no such index."""
        spec = node.link_spec
        key = (spec.primary_table, spec.secondary_table)
        links = self._links.get(key)
        if links is None:
            cached = self._engine.storage.get_link_table(*key)
            if not isinstance(cached, ReversibleLinks):
                raise _CannotSearchBackwards
            links = self._links[key] = cached.links_back()
            if not links.keys() <= self._ids(spec.secondary_table):
                raise _CannotSearchBackwards  # Some link leads nowhere.
        return links

    def _check(self, table: str, predicate: RowPredicate) -> None:
        """
        Give up unless every reference which this predicate follows leads somewhere.

        The search from each candidate reports a dangling reference which it meets. To
        meet the same ones takes the same walk, so it is left to do so.
        """
        wanted: dict[str, dict[str, None]] = {}
        followed: list[tuple[str, LinkedMatch | ForeignMatch]] = []
        self._plan(table, predicate, wanted, followed)
        for name, columns in wanted.items():  # Each table is read once, if at all.
            self._columns(name, *columns)
        for name, node in followed:
            if isinstance(node, LinkedMatch):
                self._links_to(node)
            elif node.require_target:
                [known] = self._columns(node.table, node.remote_column)
                [used] = self._columns(name, node.local_column)
                if not set(used.values()) <= set(known.values()):
                    raise _CannotSearchBackwards

    def _plan(
        self,
        table: str,
        node: RowPredicate,
        wanted: dict[str, dict[str, None]],
        followed: list[tuple[str, LinkedMatch | ForeignMatch]],
    ) -> None:
        """List the columns which a predicate looks at, and the references it follows."""
        used: Iterable[str] = ()
        if isinstance(node, BooleanMatch):
            for child in node.operands:
                self._plan(table, child, wanted, followed)
        elif isinstance(node, LinkedMatch):
            followed.append((table, node))
            self._plan(node.link_spec.secondary_table, node.predicate, wanted, followed)
        elif isinstance(node, ForeignMatch):
            followed.append((table, node))
            used = (node.local_column,)
            self._want(node.table, (node.remote_column,), wanted)
            self._plan(node.table, node.predicate, wanted, followed)
        elif isinstance(node, TextMatch):
            used = node.columns
        elif isinstance(node, IdentifierMatch):
            used = (node.scheme_column, node.value_column)
        elif isinstance(node, (ValueMatch, ComparisonMatch)):
            used = (node.column,)
        else:  # Counts may be of related values, and providers choose for themselves.
            raise _CannotSearchBackwards
        self._want(table, used, wanted)

    def _want(
        self, table: str, columns: Iterable[str], wanted: dict[str, dict[str, None]]
    ) -> None:
        """Note some columns of a table to read, along with its ID."""
        cached = self._engine._table(table)
        chosen = dict.fromkeys(columns)
        if not chosen.keys() <= set(cached.column_headings):
            raise _CannotSearchBackwards
        wanted.setdefault(table, {str(cached.id_column): None}).update(chosen)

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
        if isinstance(node, TextMatch):
            return self._with_text(table, node, ids)
        among = self._ids(table) if ids is None else ids
        if isinstance(node, IdentifierMatch):
            schemes, values = self._columns(
                table, node.scheme_column, node.value_column
            )
            key = normalized_identifier_key(
                node.normalized_scheme, node.normalized_value
            )
            return {
                row_id
                for row_id in among
                if identifier_key(schemes.get(row_id), values.get(row_id)) == key
            }
        leaf = cast(ValueMatch | ComparisonMatch, node)
        operator = leaf.operator if isinstance(leaf, ComparisonMatch) else "eq"
        [column] = self._columns(table, leaf.column)
        return {
            row_id
            for row_id in among
            if compare(column.get(row_id), operator, leaf.value)
        }

    def _with_text(
        self, table: str, node: TextMatch, ids: set[int] | None
    ) -> set[int]:
        """Find the rows with a term in any of some columns."""
        test = text_test(node.term, exact=node.exact)
        found: set[int] = set()
        for column in self._columns(table, *node.columns):
            chosen: Iterable[tuple[int, Any]] = (
                column.items()
                if ids is None
                else ((row_id, column.get(row_id, "")) for row_id in ids - found)
            )
            found.update(
                row_id for row_id, value in chosen if value != "" and test(value)
            )
        return found

    def _keep(self, table: str, found: set[int], ids: set[int] | None) -> set[int]:
        """Drop IDs which are not among the candidates, or have no row at all."""
        return found & (self._ids(table) if ids is None else ids)

    def _boolean(
        self, table: str, node: BooleanMatch, ids: set[int] | None
    ) -> set[int]:
        """Combine the operands, narrowing the candidates for each next one of AND."""
        if node.operator == "or":
            found: set[int] = set()
            for child in node.operands:
                found |= self._among(table, child, ids)
            return found
        everything = set(self._ids(table)) if ids is None else ids
        if node.operator == "not":
            return everything - self._among(table, node.operands[0], ids)
        for child in node.operands:
            ids = self._among(table, child, ids)
        return everything if ids is None else ids

    def _linked(self, node: LinkedMatch) -> set[int]:
        """Follow links back from the matches in the related table."""
        links = self._links_to(node)
        kind = node.link_type
        typed = node.link_spec.type_link_col is not None
        targets = self._all(node.link_spec.secondary_table, node.predicate)
        return {
            source
            for target in targets & links.keys()
            for source, _, stored in links[target]
            if kind is LINK_TYPE_UNSET or (stored if typed else None) == kind
        }

    def _foreign(self, table: str, node: ForeignMatch) -> set[int]:
        """Find the rows whose value refers to a match in the other table."""
        [others] = self._columns(node.table, node.remote_column)
        wanted = {
            others.get(row_id) for row_id in self._all(node.table, node.predicate)
        }
        wanted.discard(None)
        if not wanted:
            return set()
        if node.local_column == self._engine._table(table).id_column:
            return cast(set[int], wanted)
        [column] = self._columns(table, node.local_column)
        return {row_id for row_id, value in column.items() if value in wanted}


__all__ = ["ReversibleLinks", "WholeTable", "WholeTableSearch", "text_test"]
