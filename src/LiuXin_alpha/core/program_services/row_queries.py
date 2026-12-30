"""
Run structured, paginated row queries for Core.

A query uses the cache when its planner covers the request and otherwise reads
through the configured read source, applying the same filtering, sorting and
paging rules. Request shapes are declared by the ``rows`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.execution_bounds import (
    PAGE_ROWS,
    bounded_table_rows,
)
from LiuXin_alpha.core.payloads import boolean, integer_value, optional_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import (
    _flatten_text,
    _payload,
)
from LiuXin_alpha.core.program_services.rows import row_record, row_values, table_schema

if TYPE_CHECKING:
    from LiuXin_alpha.caches.api import (
        CacheFilterOperator,
        CachePredicate,
        CacheQuery,
        CacheRelation,
        CacheSort,
    )
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


# Todo: Definitely a util of some sort - possibly in core.utils. But not here
def _sort_value(value: object) -> tuple[int, Any]:
    """
    Build an ascending sort key grouping bools, numbers, text, sequences, fallback objects, then None.

    Text uses casefolded value then original spelling as a tie-breaker. Sequences
    recurse and fallback objects use repr. No cycle guard or special nonfinite-
    number ordering is provided; reversing these keys also reverses type groups.

    Example:
        >>> sorted([None, "a", 3, False], key=_sort_value)
        [False, 3, 'a', None]


    :param value: Row-field value to translate into a type-ranked sorting key.
    :return: Rank and within-rank key; ordinary comparable values are ordered without mixing their native types.
    """
    if value is None:
        return (5, "")
    if isinstance(value, bool):
        return (0, int(value))
    if isinstance(value, (int, float)):
        return (1, value)
    if isinstance(value, str):
        return (2, (value.casefold(), value))
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        return (3, tuple(_sort_value(item) for item in value))
    return (4, repr(value))


def _array(value: object, name: str) -> Sequence[Any]:
    """
    Require a request value to be a non-string sequence.

    Example:
        >>> _array([1, 2], "ids")
        [1, 2]


    :param value: Request value to check.
    :param name: Field path named in the error message.
    :return: The value itself.
    :raises CoreDispatchError: If the value is a string, bytes or not a sequence.
    """
    if not isinstance(value, Sequence) or isinstance(value, (str, bytes)):
        raise CoreDispatchError(f"`{name}` must be an array.")
    return value


def _cache_predicates(raw_predicates: Sequence[Any]) -> list[CachePredicate]:
    """
    Build structured predicates from request objects with field, operator and value.

    Example:
        >>> _cache_predicates([{"field": "title", "operator": "eq", "value": "A"}])[0].field
        'title'


    :param raw_predicates: Request entries, each an object.
    :return: Predicates in request order.
    :raises CoreDispatchError: For a non-object entry, missing text fields or an unknown operator name.
    """
    from LiuXin_alpha.caches.api import CacheFilterOperator, CachePredicate

    predicates: list[CachePredicate] = []
    for raw in raw_predicates:
        if not isinstance(raw, Mapping):
            raise CoreDispatchError("Every `predicates` entry must be an object.")
        field_name = _required_text(raw, "field")
        operator_name = _required_text(raw, "operator")
        try:
            operator = CacheFilterOperator(operator_name)
        except ValueError as exc:
            raise CoreDispatchError(
                f"Unknown predicate operator: {operator_name!r}."
            ) from exc
        predicates.append(
            CachePredicate(
                field=field_name,
                operator=operator,
                value=raw.get("value"),
            )
        )
    return predicates


def _cache_relation(raw_relation: object) -> CacheRelation | None:
    """
    Build the optional relation filter from a request object with table, ids and type_filter.

    Example:
        >>> _cache_relation({"table": "works", "ids": [7]}).ids
        (7,)


    :param raw_relation: Request value, or None for no relation filter.
    :return: Relation filter, or None.
    :raises CoreDispatchError: For a non-object relation, non-array ids, non-integer ids or a missing table.
    """
    from LiuXin_alpha.caches.api import CacheRelation

    if raw_relation is None:
        return None
    if not isinstance(raw_relation, Mapping):
        raise CoreDispatchError("`relation` must be an object or null.")
    raw_ids = _array(raw_relation.get("ids", ()), "relation.ids")
    relation_ids = [integer_value(value, "relation.ids") for value in raw_ids]
    return CacheRelation(
        table=_required_text(raw_relation, "table"),
        ids=tuple(relation_ids),
        type_filter=(
            None
            if raw_relation.get("type_filter") is None
            else str(raw_relation["type_filter"])
        ),
    )


def _cache_sort(raw_sort: Sequence[Any]) -> list[CacheSort]:
    """
    Build sort keys from field names or objects with field and ascending.

    Example:
        >>> [key.field for key in _cache_sort(["title", {"field": "id", "ascending": False}])]
        ['title', 'id']


    :param raw_sort: Request entries, each a string or an object.
    :return: Sort keys in request order.
    :raises CoreDispatchError: For an entry that is neither, a missing field or a non-boolean ascending.
    """
    from LiuXin_alpha.caches.api import CacheSort

    sort: list[CacheSort] = []
    for raw in raw_sort:
        if isinstance(raw, str):
            sort.append(CacheSort(raw))
            continue
        if not isinstance(raw, Mapping):
            raise CoreDispatchError("Every `sort` entry must be a string or object.")
        sort.append(
            CacheSort(
                field=_required_text(raw, "field"),
                ascending=boolean(raw, "ascending", True),
            )
        )
    return sort


# Todo: We need a class to represent a query?
#  I start to see the logic - everything is a mapping because it's very close to the wire - and text is coming in in
#  that form. I suppose that does make sense. There's an efficiency/clarity/typing trade off. We may be able to make the typing better with protocols
def _cache_query(payload: Mapping[str, Any]) -> CacheQuery:
    """
    Normalize a request into the shared structured-query records without executing it.

    Array fields require non-str/non-bytes Sequences. Predicate operator names
    are case-sensitive; predicate values pass to CachePredicate validation.
    Relation IDs follow the same strict integer contract as scalar IDs.
    Sort strings remain unstripped; object sort fields are stripped and their
    ascending flag must be a boolean. Projection/text-field entries are stringified.
    Offset defaults to zero; limit defaults to 1,000 and is capped there,
    with zero requesting counts only. Explicit null also selects the default.
    Cache record validation errors are not wrapped.

    Example:
        >>> spec = _cache_query({"table": "works", "limit": 0})
        >>> spec.table, spec.offset, spec.limit
        ('works', 0, 0)


    :param payload: Mapping with required table and optional predicates, relation, text, text_fields, sort, projection, offset, and limit.
    :return: CacheQuery with tuple-valued collections and nonnegative paging bounds.
    :raises CoreDispatchError: For invalid request shapes, integer fields, or unknown operator names.
    :raises TypeError: If a shared query-record constructor rejects a value's type.
    :raises ValueError: If a shared query-record constructor rejects a value's content.
    """
    from LiuXin_alpha.caches.api import CacheQuery

    table = _required_text(payload, "table")
    predicates = _cache_predicates(_array(payload.get("predicates", ()), "predicates"))
    relation = _cache_relation(payload.get("relation"))
    sort = _cache_sort(_array(payload.get("sort", ()), "sort"))
    text_fields = _array(payload.get("text_fields", ()), "text_fields")
    projection = _array(payload.get("projection", ()), "projection")

    page_limit = optional_int(payload, "limit", default=PAGE_ROWS, minimum=0)
    return CacheQuery(
        table=table,
        predicates=tuple(predicates),
        relation=relation,
        text=str(payload.get("text", "") or ""),
        text_fields=tuple(str(value) for value in text_fields),
        sort=tuple(sort),
        projection=tuple(str(value) for value in projection),
        offset=int(optional_int(payload, "offset", default=0, minimum=0) or 0),
        limit=PAGE_ROWS if page_limit is None else min(PAGE_ROWS, page_limit),
    )


def _matches_membership(
    value: Any, operator: CacheFilterOperator, expected: Any
) -> bool:
    """
    Evaluate an EQ or IN predicate, testing each element of a non-string sequence.

    EQ tests whether a sequence contains the expected value, otherwise equality.
    IN tests whether any element, or the value itself, is among the expected values.

    Example:
        >>> from LiuXin_alpha.caches.api import CacheFilterOperator
        >>> _matches_membership(["a", "b"], CacheFilterOperator.IN, ("b", "c"))
        True


    :param value: Raw row field, including None for a missing field.
    :param operator: CacheFilterOperator.EQ or CacheFilterOperator.IN.
    :param expected: Expected value for EQ, or an iterable of values for IN.
    :return: Whether the field satisfies the membership predicate.
    """
    from LiuXin_alpha.caches.api import CacheFilterOperator

    is_sequence = isinstance(value, Sequence) and not isinstance(value, (str, bytes))
    if operator == CacheFilterOperator.EQ:
        return expected in value if is_sequence else bool(value == expected)
    expected_values = tuple(expected)
    if is_sequence:
        return any(item in expected_values for item in value)
    return value in expected_values


def _matches_order(value: Any, operator: CacheFilterOperator, expected: Any) -> bool:
    """
    Evaluate an LT, LTE, GT or GTE predicate; incomparable values do not match.

    Example:
        >>> from LiuXin_alpha.caches.api import CacheFilterOperator
        >>> _matches_order(3, CacheFilterOperator.GTE, 3), _matches_order("a", CacheFilterOperator.LT, 1)
        (True, False)


    :param value: Raw row field, including None for a missing field.
    :param operator: One of the four ordered comparison operators; any other is treated as GTE.
    :param expected: Value to compare against.
    :return: The comparison result, or False when the values raise TypeError.
    """
    from LiuXin_alpha.caches.api import CacheFilterOperator

    try:
        if operator == CacheFilterOperator.LT:
            return bool(value < expected)
        if operator == CacheFilterOperator.LTE:
            return bool(value <= expected)
        if operator == CacheFilterOperator.GT:
            return bool(value > expected)
        # GTE is the one operator left.
        return bool(value >= expected)
    except TypeError:
        return False


def _matches(value: Any, predicate: CachePredicate) -> bool:
    """
    Evaluate one structured predicate against a database-side field value.

    EQ tests membership for non-string Sequences; IN tests any element against
    the expected values. Text operations casefold flattened values. IS_NULL
    inverts only for the literal False, not every falsey value. Ordered
    comparisons treat TypeError as a non-match; other comparison failures
    propagate.

    Example:
        >>> from LiuXin_alpha.caches.api import CacheFilterOperator, CachePredicate
        >>> predicate = CachePredicate("tags", CacheFilterOperator.EQ, "history")
        >>> _matches(["history", "science"], predicate)
        True


    :param value: Raw row field, including None for a missing field.
    :param predicate: Validated predicate exposing operator and expected value.
    :return: Whether this field satisfies the predicate under database-side matching rules.
    """
    from LiuXin_alpha.caches.api import CacheFilterOperator

    operator = predicate.operator
    expected = predicate.value
    if operator == CacheFilterOperator.IS_NULL:
        is_null = value is None
        return is_null if expected is not False else not is_null
    if operator in (CacheFilterOperator.EQ, CacheFilterOperator.IN):
        return _matches_membership(value, operator, expected)
    if operator == CacheFilterOperator.CONTAINS:
        return str(expected).casefold() in _flatten_text(value)
    if operator == CacheFilterOperator.PREFIX:
        return _flatten_text(value).startswith(str(expected).casefold())
    return _matches_order(value, operator, expected)


def _related_ids(
    runtime: CoreRuntime, source: Any, spec: CacheQuery, relation: CacheRelation
) -> set[int]:
    """
    Collect the IDs of rows in the queried table that are linked to the relation's targets.

    Missing target rows are skipped; linked rows without an ID are ignored.

    Example:
        >>> ids = _related_ids(runtime, source, spec, spec.relation)  # doctest: +SKIP


    :param runtime: Runtime used to read each linked row's ID.
    :param source: Read source that looks up targets and their interlinked rows.
    :param spec: Query naming the table whose rows are collected.
    :param relation: The query's relation filter: target table, target IDs and type filter.
    :return: Row IDs of linked rows in the queried table.
    """
    related_ids: set[int] = set()
    for target_id in relation.ids:
        target = source.get_row_from_id(
            relation.table,
            int(target_id),
        )
        if target is None:
            continue
        for row in source.get_interlinked_rows(
            target_row=target,
            secondary_table=spec.table,
            type_filter=relation.type_filter,
        ):
            record = row_record(runtime, spec.table, row)
            if record["row_id"] is not None:
                related_ids.add(int(record["row_id"]))
    return related_ids


def _text_filtered(
    source: Any,
    spec: CacheQuery,
    materialized: list[tuple[Any, dict[str, Any]]],
) -> list[tuple[Any, dict[str, Any]]]:
    """
    Keep rows in which every search term appears in at least one text field.

    Terms are the query text's casefolded words. Without explicit text fields,
    every column heading of the table is searched. Without terms, rows pass
    through unchanged.

    Example:
        >>> kept = _text_filtered(source, spec, materialized)  # doctest: +SKIP


    :param source: Read source supplying column headings when the query names no text fields.
    :param spec: Query carrying the text and text fields.
    :param materialized: Row and field-value pairs to filter.
    :return: The matching pairs in their original order, or the input list when there are no terms.
    """
    terms = tuple(term for term in str(spec.text).casefold().split() if term)
    if not terms:
        return materialized
    fields = tuple(spec.text_fields)
    if not fields:
        fields = tuple(str(value) for value in source.get_column_headings(spec.table))
    return [
        (row, values)
        for row, values in materialized
        if all(
            any(term in _flatten_text(values.get(field)) for field in fields)
            for term in terms
        )
    ]


def _sort_rows(
    runtime: CoreRuntime,
    spec: CacheQuery,
    materialized: list[tuple[Any, dict[str, Any]]],
) -> None:
    """
    Sort rows in place by the query's sort keys, or by row ID when it has none.

    Keys are applied last to first with stable sorts, so the first key wins.
    Without keys, rows without an ID sort after the others.

    Example:
        >>> _sort_rows(runtime, spec, materialized)  # doctest: +SKIP


    :param runtime: Runtime used to read each row's ID.
    :param spec: Query carrying the table and sort keys.
    :param materialized: Row and field-value pairs, sorted in place.
    :return: None.
    """
    for sort_spec in reversed(tuple(spec.sort)):
        materialized.sort(
            key=lambda item: _sort_value(item[1].get(sort_spec.field)),
            reverse=not sort_spec.ascending,
        )
    if not spec.sort:
        materialized.sort(
            key=lambda item: (
                row_record(runtime, spec.table, item[0])["row_id"] is None,
                row_record(runtime, spec.table, item[0])["row_id"] or 0,
            )
        )


def _database_query(
    runtime: CoreRuntime,
    spec: CacheQuery,
) -> dict[str, Any]:
    """
    Materialize, filter, order, and page rows when the read source has no structured-query method.

    Identifier-less views use the database driver directly; other tables use
    the selected read source. Relation filtering unions linked row IDs across
    existing targets. Predicates are ANDed, and each whitespace-separated text
    term must occur in some selected field. Stable sort priorities follow request
    order; absent sorting uses numeric row IDs, with missing IDs last.

    A zero limit skips sorting and record projection. Without a filter it asks the
    source for its count and reads no rows, so it works on a table of any size;
    with one, rows are still scanned.
    All matching rows are counted before paging. complete=True describes query
    coverage rather than the last page; generation=0 and source="database" are
    fixed adapter labels. This path caps legacy scans at 10,000 rows and adds
    no enclosing read transaction.

    Example:
        >>> spec = _cache_query({"table": "works", "limit": 0})
        >>> counts = _database_query(runtime, spec)  # doctest: +SKIP


    :param runtime: Runtime supplying schema, raw driver access, and row/relation read methods.
    :param spec: Normalized CacheQuery controlling filtering, projection, sorting, and paging.
    :return: Records, pre-page total_count, paging bounds, and fixed completeness/source metadata.
    """
    source = runtime.services.read_source
    schema = table_schema(
        runtime,
        str(spec.table),
        include_relations=False,
    )
    if schema.get("id_column") is None:
        # Identifier-less lookup views cannot be materialized as Database
        # Row objects because their values are intentionally non-unique.
        # Keep that driver quirk inside Core and return wire records.
        reader = runtime.services.database.driver_wrapper
    else:
        reader = source

    count: Callable[[str], int] | None = getattr(reader, "get_record_count", None)
    filtered = spec.relation is not None or spec.predicates or spec.text.strip()
    if spec.limit == 0 and not filtered and callable(count):
        return {
            "records": [],
            "total_count": int(count(spec.table)),
            "offset": spec.offset,
            "limit": 0,
            "complete": True,
            "generation": 0,
            "source": "database",
        }
    rows = bounded_table_rows(reader, spec.table)

    if spec.relation is not None:
        related_ids = _related_ids(runtime, source, spec, spec.relation)
        rows = [
            row
            for row in rows
            if row_record(runtime, spec.table, row)["row_id"] in related_ids
        ]

    materialized = [(row, row_values(row)) for row in rows]
    for predicate in spec.predicates:
        materialized = [
            (row, values)
            for row, values in materialized
            if _matches(values.get(predicate.field), predicate)
        ]

    materialized = _text_filtered(source, spec, materialized)

    # Count-only queries return no row records. Ordering would needlessly
    # coerce identifiers, including valid text keys in bookkeeping tables.
    if spec.limit != 0:
        _sort_rows(runtime, spec, materialized)

    total_count = len(materialized)
    end = None if spec.limit is None else spec.offset + spec.limit
    visible = materialized[spec.offset : end]
    return {
        "records": [
            row_record(
                runtime,
                spec.table,
                row,
                projection=spec.projection,
            )
            for row, _values in visible
        ],
        "total_count": total_count,
        "offset": spec.offset,
        "limit": spec.limit,
        "complete": True,
        "generation": 0,
        "source": "database",
    }


def rows_query(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Run a structured read without retrying failed cache queries in the database.

    Known cache table/query capability limits use ``read_query_unavailable``;
    other failures retain their normal Core error path. Database-backed
    count-only queries skip ordering and row projection. Only absence of a
    callable query_cache selects that database path. Cache responses must be
    CacheQueryResult instances; their completeness and generation are preserved,
    rather than inferred from page length.

    Example:
        >>> result = rows_query(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing the selected read source and database fallback primitives.
    :param query: Query carrying the structured payload accepted by _cache_query.
    :return: Records and query metadata, labelled cache or database according to the chosen execution path.
    :raises CoreDispatchError: If request validation fails, cache capability is unavailable, or its result type is invalid.
    """
    spec = _cache_query(_payload(query))
    source = runtime.services.read_source
    query_cache = getattr(source, "query_cache", None)
    if not callable(query_cache):
        return _database_query(runtime, spec)
    from LiuXin_alpha.caches.api import (
        CacheQueryResult,
        UnknownCacheTableError,
        UnsupportedCacheQueryError,
    )

    try:
        result = query_cache(spec)
    except (UnknownCacheTableError, UnsupportedCacheQueryError) as exc:
        raise CoreDispatchError(
            "The configured read source cannot serve this query.",
            code="read_query_unavailable",
            details={"table": spec.table, "reason": type(exc).__name__},
        ) from exc
    if not isinstance(result, CacheQueryResult):
        raise CoreDispatchError("Cache read source returned an invalid query result.")
    return {
        "records": [
            {
                "table": str(record.table),
                "row_id": int(record.row_id),
                "values": dict(record.values),
            }
            for record in result.records
        ],
        "total_count": int(result.total_count),
        "offset": int(result.offset),
        "limit": result.limit,
        "complete": bool(result.complete),
        "generation": int(result.generation),
        "source": "cache",
    }
