"""
Read schemas and rows, and apply administrative row and relation writes, for Core.

Reads use the cache when its query planner covers the request and otherwise
the configured read source, with the same filtering, sorting and paging rules.
Administrative writes go through Catalog-owned repositories or portable macros
and reconcile caches after the commit; the remote ``admin`` capability guards
them. Request shapes are declared by the matching endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.execution_bounds import (
    PAGE_ROWS,
    bounded_table_rows,
)
from LiuXin_alpha.core.payloads import boolean, integer_value, optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import (
    _flatten_text,
    _mapping,
    _payload,
)

if TYPE_CHECKING:
    from LiuXin_alpha.caches.api import CachePredicate, CacheQuery
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


# Todo: Definitely a util of some sort - possibly in core.utils. But not here
def _row_values(row: Any) -> dict[str, Any]:
    """
    Copy row fields from Mapping, row_dict, or keys/__getitem__ support in that precedence order.

    Only the keys-based fallback stringifies keys, potentially overwriting earlier
    collisions. Attribute, key iteration, and item lookup failures propagate.

    Example:
        >>> from types import SimpleNamespace
        >>> _row_values(SimpleNamespace(row_dict={"work_id": 7}))
        {'work_id': 7}


    :param row: Mapping, row-like object, or keys/item-access object returned by a read source.
    :return: Shallow dictionary of row fields; nested values remain unconverted.
    :raises CoreDispatchError: If no supported row representation is available.
    """
    if isinstance(row, Mapping):
        return dict(row)
    values = getattr(row, "row_dict", None)
    if isinstance(values, Mapping):
        return dict(values)
    keys = getattr(row, "keys", None)
    get_item = getattr(row, "__getitem__", None)
    if callable(keys) and callable(get_item):
        raw_keys = keys()
        if isinstance(raw_keys, Iterable):
            return {str(key): get_item(key) for key in raw_keys}
    raise CoreDispatchError(
        f"Read source returned a non-row value: {type(row).__name__}."
    )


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


# Todo: Simple dict might not be the best to characterize the schema for a table? This should be a solved problem in one of the orm libraries.
# Todo: Find one MIT liscenced and use their code?
# Todo: General review - do all these methods need to be semi private?
def _schema_for_table(
    runtime: CoreRuntime,
    table: str,
    *,
    include_relations: bool = True,
) -> dict[str, Any]:
    """
    Describe table columns, heuristic ID, view status, optional relationships, and the adapter's advisory write flag.

    Heading reads must succeed. View lookup errors default to non-view; ID
    lookup is attempted only with an ID-like heading and falls back to the first
    such heading in source order. Relationship errors yield empty. Writable is
    false only for detected views or database_version/languages, not a backend
    permission check or a guard automatically applied by mutation handlers.

    Example:
        >>> schema = _schema_for_table(runtime, "works", include_relations=False)  # doctest: +SKIP


    :param runtime: Runtime whose database and driver wrapper supply schema introspection.
    :param table: Table name passed through without independent existence validation here.
    :param include_relations: Whether to call relationship introspection; false returns an empty related_tables list.
    :return: Table description with ordered columns, ID hint, flags, write-block explanation, and sorted relationship names.
    """
    database = runtime.services.database
    wrapper = database.driver_wrapper
    columns = [str(value) for value in database.get_column_headings(table)]
    try:
        is_view = bool(wrapper.is_view(table))
    except Exception:
        is_view = False
    id_column: str | None = None
    obvious_ids = [
        column for column in columns if column == "id" or column.endswith("_id")
    ]
    if obvious_ids:
        try:
            id_column = str(wrapper.get_id_column(table))
        except Exception:
            id_column = obvious_ids[0]
    related_tables: list[str] = []
    if include_relations:
        try:
            related_tables = sorted(
                str(value)
                for value in wrapper.get_interlinked_tables(table)
                if str(value) != table
            )
        except Exception:
            related_tables = []
    write_block_reason: str | None = None
    if is_view:
        write_block_reason = "Views and compatibility surfaces are read-only."
    elif table in {"database_version", "languages"}:
        write_block_reason = "This table is managed reference data and is read-only."
    return {
        "name": table,
        "columns": columns,
        "id_column": id_column,
        "is_view": is_view,
        "writable": write_block_reason is None,
        "write_block_reason": write_block_reason,
        "related_tables": related_tables,
        "relations_included": include_relations,
    }


def schema_tables(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Describe every database-advertised table in sorted name order without loading relationship metadata.

    Names are stringified but not deduplicated. A failure describing any table
    aborts the result; no read-source capability check is performed separately.

    Example:
        >>> result = schema_tables(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying database table enumeration and schema introspection.
    :param query: Query envelope, ignored; no filters or include-relations option is consumed.
    :return: Ordered tables descriptions and count of enumerated names.
    """
    del query
    tables = sorted(str(value) for value in runtime.services.database.get_tables())
    return {
        "tables": [
            _schema_for_table(
                runtime,
                table,
                include_relations=False,
            )
            for table in tables
        ],
        "count": len(tables),
    }


# Todo: Same problem - we need a better return class for this?
def schema_table(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Require a database-advertised table name and describe its columns and relationships.

    Example:
        >>> schema = schema_table(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying the database's table names and schema methods.
    :param query: Query with required stripped, case-sensitive table text.
    :return: Single schema description including relationship introspection and advisory writability.
    :raises CoreDispatchError: If table text is absent/blank or not among advertised names.
    """
    table = _required_text(_payload(query), "table")
    tables = {str(value) for value in runtime.services.database.get_tables()}
    if table not in tables:
        raise CoreDispatchError(f"Unknown readable table: {table!r}.")
    return _schema_for_table(
        runtime,
        table,
        include_relations=True,
    )


# Todo: Surely we have either a better class for the return of this, or we should create a better class for this in databases
def _row_record(
    runtime: CoreRuntime,
    table: str,
    row: Any,
    *,
    projection: Sequence[str] = (),
) -> dict[str, Any]:
    """
    Project row values into a table/row_id/values record, preserving the ID column even with a field projection.

    ID lookup errors fall back to the first ID-like row key, then literal id.
    Missing projected fields become None. Exposed row_id is int-converted when
    present, while its value inside values remains the original object; malformed
    or textual nonnumeric IDs therefore raise during record construction.

    Example:
        >>> from types import SimpleNamespace
        >>> runtime = SimpleNamespace(services=SimpleNamespace(database=object()))
        >>> _row_record(runtime, "works", {"id": "7", "title": "A Book"}, projection=("title",))["row_id"]
        7


    :param runtime: Runtime providing optional driver ID-column introspection.
    :param table: Table label and driver introspection argument.
    :param row: Value accepted by _row_values.
    :param projection: Field names to retain; empty keeps all fields and nonempty always retains/adds the ID column.
    :return: New record with integer-or-None row_id and shallow raw/projected values.
    """
    values = _row_values(row)
    try:
        id_column = str(runtime.services.database.driver_wrapper.get_id_column(table))
    except Exception:
        id_column = next(
            (key for key in values if str(key) == "id" or str(key).endswith("_id")),
            "id",
        )
    if projection:
        projected = {str(name): values.get(str(name)) for name in projection}
        if id_column not in projected:
            projected[id_column] = values.get(id_column)
        values = projected
    raw_id = values.get(id_column)
    return {
        "table": table,
        "row_id": None if raw_id is None else int(raw_id),
        "values": values,
    }


# Todo: Likewise - perhaps even a CoreRowReturn class if there's nothing suitable in the DB
# Todo: Overuse of mappings in general, where dataclasses would be better
def rows_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read one row through the selected read source and project it, treating None as ordinary absence.

    complete is always True. The source label depends on whether a cache is
    configured, not on a fresh measurement of where this particular read ran.

    Example:
        >>> result = rows_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing read-source row lookup, schema introspection, and optional cache identity.
    :param query: Query with required table text and integer row_id, excluding bool.
    :return: record (possibly None), complete=True, and cache/database source label.
    """
    payload = _payload(query)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    row = runtime.services.read_source.get_row_from_id(table, row_id)
    return {
        "record": (None if row is None else _row_record(runtime, table, row)),
        "complete": True,
        "source": ("cache" if runtime.services.cache is not None else "database"),
    }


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
    from LiuXin_alpha.caches.api import (
        CacheFilterOperator,
        CachePredicate,
        CacheQuery,
        CacheRelation,
        CacheSort,
    )

    table = _required_text(payload, "table")
    raw_predicates = payload.get("predicates", ())
    if not isinstance(raw_predicates, Sequence) or isinstance(
        raw_predicates,
        (str, bytes),
    ):
        raise CoreDispatchError("`predicates` must be an array.")
    predicates = []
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

    relation = None
    raw_relation = payload.get("relation")
    if raw_relation is not None:
        if not isinstance(raw_relation, Mapping):
            raise CoreDispatchError("`relation` must be an object or null.")
        raw_ids = raw_relation.get("ids", ())
        if not isinstance(raw_ids, Sequence) or isinstance(
            raw_ids,
            (str, bytes),
        ):
            raise CoreDispatchError("`relation.ids` must be an array.")
        relation_ids = [integer_value(value, "relation.ids") for value in raw_ids]
        relation = CacheRelation(
            table=_required_text(raw_relation, "table"),
            ids=tuple(relation_ids),
            type_filter=(
                None
                if raw_relation.get("type_filter") is None
                else str(raw_relation["type_filter"])
            ),
        )

    raw_sort = payload.get("sort", ())
    if not isinstance(raw_sort, Sequence) or isinstance(
        raw_sort,
        (str, bytes),
    ):
        raise CoreDispatchError("`sort` must be an array.")
    sort = []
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

    text_fields = payload.get("text_fields", ())
    projection = payload.get("projection", ())
    for name, raw in (
        ("text_fields", text_fields),
        ("projection", projection),
    ):
        if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
            raise CoreDispatchError(f"`{name}` must be an array.")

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


def _matches(value: Any, predicate: CachePredicate) -> bool:
    """
    Evaluate one structured predicate against a database-side field value.

    EQ tests membership for non-string Sequences; IN tests any element against
    the expected values. Text operations casefold flattened values. IS_NULL
    inverts only for the literal False, not every falsey value. Ordered
    comparisons treat TypeError as a non-match; other comparison failures
    propagate. Unknown operators return False.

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
    if operator == CacheFilterOperator.EQ:
        if isinstance(value, Sequence) and not isinstance(
            value,
            (str, bytes),
        ):
            return expected in value
        return bool(value == expected)
    if operator == CacheFilterOperator.IN:
        expected_values = tuple(expected)
        if isinstance(value, Sequence) and not isinstance(
            value,
            (str, bytes),
        ):
            return any(item in expected_values for item in value)
        return value in expected_values
    if operator == CacheFilterOperator.CONTAINS:
        return str(expected).casefold() in _flatten_text(value)
    if operator == CacheFilterOperator.PREFIX:
        return _flatten_text(value).startswith(str(expected).casefold())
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

    A zero limit skips sorting and record projection, not scanning or filtering.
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
    schema = _schema_for_table(
        runtime,
        str(spec.table),
        include_relations=False,
    )
    if schema.get("id_column") is None:
        # Identifier-less lookup views cannot be materialized as Database
        # Row objects because their values are intentionally non-unique.
        # Keep that driver quirk inside Core and return wire records.
        rows = bounded_table_rows(runtime.services.database.driver_wrapper, spec.table)
    else:
        rows = bounded_table_rows(source, spec.table)

    if spec.relation is not None:
        related_ids: set[int] = set()
        for target_id in spec.relation.ids:
            target = source.get_row_from_id(
                spec.relation.table,
                int(target_id),
            )
            if target is None:
                continue
            for row in source.get_interlinked_rows(
                target_row=target,
                secondary_table=spec.table,
                type_filter=spec.relation.type_filter,
            ):
                record = _row_record(runtime, spec.table, row)
                if record["row_id"] is not None:
                    related_ids.add(int(record["row_id"]))
        rows = [
            row
            for row in rows
            if _row_record(runtime, spec.table, row)["row_id"] in related_ids
        ]

    materialized = [(row, _row_values(row)) for row in rows]
    for predicate in spec.predicates:
        materialized = [
            (row, values)
            for row, values in materialized
            if _matches(values.get(predicate.field), predicate)
        ]

    terms = tuple(term for term in str(spec.text).casefold().split() if term)
    if terms:
        fields = tuple(spec.text_fields)
        if not fields:
            fields = tuple(
                str(value) for value in source.get_column_headings(spec.table)
            )
        materialized = [
            (row, values)
            for row, values in materialized
            if all(
                any(term in _flatten_text(values.get(field)) for field in fields)
                for term in terms
            )
        ]

    # Count-only queries return no row records. Ordering would needlessly
    # coerce identifiers, including valid text keys in bookkeeping tables.
    if spec.limit != 0:
        for sort_spec in reversed(tuple(spec.sort)):
            materialized.sort(
                key=lambda item: _sort_value(item[1].get(sort_spec.field)),
                reverse=not sort_spec.ascending,
            )
        if not spec.sort:
            materialized.sort(
                key=lambda item: (
                    _row_record(runtime, spec.table, item[0])["row_id"] is None,
                    _row_record(runtime, spec.table, item[0])["row_id"] or 0,
                )
            )

    total_count = len(materialized)
    end = None if spec.limit is None else spec.offset + spec.limit
    visible = materialized[spec.offset : end]
    return {
        "records": [
            _row_record(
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


def relations_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List related rows and optionally raw link rows for one read-source row.

    Missing primary rows yield empty complete lists without a source label.
    type_filter applies to related rows but not to optional link_rows, which
    can therefore describe a broader set of links. No paging is applied.
    A populated result's source label reflects cache configuration, not a probe.

    Example:
        >>> links = relations_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying row/relation reads and record projection.
    :param query: Query with table, row_id, related_table, optional type_filter, and boolean include_link_rows.
    :return: records, link_records, complete=True, and a source label when the primary row exists.
    """
    payload = _payload(query)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    source = runtime.services.read_source
    row = source.get_row_from_id(table, row_id)
    if row is None:
        return {
            "records": [],
            "link_records": [],
            "complete": True,
        }
    type_filter = payload.get("type_filter")
    related_rows = source.get_interlinked_rows(
        target_row=row,
        secondary_table=related_table,
        type_filter=(None if type_filter is None else str(type_filter)),
    )
    link_rows: Sequence[Any] = ()
    if boolean(payload, "include_link_rows", False):
        link_rows = source.get_interlink_rows(
            primary_row=row,
            secondary_table=related_table,
        )
    return {
        "records": [
            _row_record(runtime, related_table, related) for related in related_rows
        ],
        "link_records": [
            _row_record(
                runtime,
                str(getattr(link, "table", "") or "link"),
                link,
            )
            for link in link_rows
        ],
        "complete": True,
        "source": ("cache" if runtime.services.cache is not None else "database"),
    }


def admin_row_delete_impact(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Ask the library to describe a raw row deletion's impact without deleting it.

    The sample limit defaults to three and must be nonnegative; explicit None
    becomes zero. Dependency discovery and report semantics belong to the library.

    Example:
        >>> impact = admin_row_delete_impact(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose library supports deletion-impact inspection.
    :param query: Query containing table, row_id, and optional sample_limit.
    :return: Shallow dictionary copy of the library's impact report.
    """
    payload = _payload(query)
    return dict(
        runtime.services.library.describe_row_delete_impact(
            table=_required_text(payload, "table"),
            row_id=_required_int(payload, "row_id"),
            sample_limit=int(
                optional_int(
                    payload,
                    "sample_limit",
                    default=3,
                    minimum=0,
                )
                or 0
            ),
        )
    )


def admin_row_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create a row through its Catalog owner and reconcile read-side state.

    Tables outside Catalog retain the low-level administrative Row adapter.
    Projection or reconciliation may fail after creation.

    Example:
        >>> receipt = admin_row_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing the database, ID introspection, and reconciliation.
    :param command: Command with table text and Mapping values for Row.from_idless_row_dict.
    :return: Reconciled table and newly created row record.
    """
    from LiuXin_alpha.databases.row import Row

    payload = _payload(command)
    table = _required_text(payload, "table")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        row_id = repository.create(_mapping(payload, "values"))
        row = repository.require(row_id)
    else:
        row = Row.from_idless_row_dict(
            runtime.services.database,
            row_dict=_mapping(payload, "values"),
            table=table,
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "record": _row_record(runtime, table, row),
        },
    )


def admin_row_update(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Update through the semantic repository when Catalog owns the table.

    Other tables retain the Library administrative adapter. Reconciliation
    is a separate post-write operation.

    Example:
        >>> receipt = admin_row_update(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose library updates raw row fields.
    :param command: Command with table, row_id, and Mapping updates.
    :return: Reconciled table/row_id and a record wrapping the library's update result.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        repository.update(row_id, _mapping(payload, "updates"))
        row = dict(repository.require(row_id))
    else:
        row = runtime.services.library.update_row_fields(
            table=table,
            row_id=row_id,
            updates=_mapping(payload, "updates"),
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "record": {
                "table": table,
                "row_id": row_id,
                "values": row,
            },
        },
    )


def admin_row_delete(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delete through the semantic repository when Catalog owns the table.

    No confirmation field or separate impact query is required by this
    handler. Other tables retain the Library administrative adapter;
    reconciliation failure does not introduce an adapter-level rollback.

    Example:
        >>> receipt = admin_row_delete(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing library deletion and post-write reconciliation.
    :param command: Command with required table and integer row_id.
    :return: Reconciled identifiers and the library result as deleted, without coercion.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    repository = runtime.services.catalog.repositories.for_table(table)
    if repository is not None:
        deleted = dict(repository.require(row_id))
        repository.delete(row_id)
    else:
        deleted = runtime.services.library.delete_row(
            table=table,
            row_id=row_id,
        )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "deleted": deleted,
        },
    )


def admin_relation_link(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Resolve both raw endpoint rows, delegate linking to the database, and reconcile.

    Both rows must exist. Priority defaults to "highest", including explicit
    None, and is otherwise passed through without the advertised integer-type
    check. Type and extra Mapping values pass through too; collisions with
    explicit keywords raise TypeError. linked=True means interlink_rows returned,
    not that an additional existence check verified a newly created link.

    Example:
        >>> receipt = admin_relation_link(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying raw database row lookup, linking, and reconciliation.
    :param command: Command with table/row_id, related_table/related_row_id, and optional priority, type, and Mapping extra.
    :return: Reconciled endpoint identifiers and linked=True after successful delegation.
    :raises CoreDispatchError: If either endpoint is absent or request validation fails.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    related_row_id = _required_int(payload, "related_row_id")
    database = runtime.services.database
    primary = database.get_row_from_id(table, row_id)
    secondary = database.get_row_from_id(
        related_table,
        related_row_id,
    )
    if primary is None or secondary is None:
        raise CoreDispatchError("Both relationship endpoint rows must exist.")
    extra = payload.get("extra", {})
    if not isinstance(extra, Mapping):
        raise CoreDispatchError("`extra` must be an object.")
    priority = payload.get("priority", "highest")
    if priority is None:
        priority = "highest"
    from LiuXin_alpha.catalog.row_mutations import link_rows

    link_rows(
        runtime.services.catalog,
        primary_row=primary,
        secondary_row=secondary,
        priority=priority,
        type=payload.get("type"),
        **dict(extra),
    )
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "related_table": related_table,
            "related_row_id": related_row_id,
            "linked": True,
        },
    )


def admin_relation_unlink(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Require both raw endpoint rows and delegate their unlinking before reconciliation.

    The database unlink result is ignored; unlinked=True reports that the call
    returned, not a removed-link count or an independent absence check.

    Example:
        >>> receipt = admin_relation_unlink(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying database row lookup, unlinking, and reconciliation.
    :param command: Command with table/row_id and related_table/related_row_id.
    :return: Reconciled endpoint identifiers and unlinked=True after successful delegation.
    :raises CoreDispatchError: If either endpoint is absent or request validation fails.
    """
    payload = _payload(command)
    table = _required_text(payload, "table")
    row_id = _required_int(payload, "row_id")
    related_table = _required_text(payload, "related_table")
    related_row_id = _required_int(payload, "related_row_id")
    database = runtime.services.database
    primary = database.get_row_from_id(table, row_id)
    secondary = database.get_row_from_id(
        related_table,
        related_row_id,
    )
    if primary is None or secondary is None:
        raise CoreDispatchError("Both relationship endpoint rows must exist.")
    from LiuXin_alpha.catalog.row_mutations import unlink_rows

    unlink_rows(runtime.services.catalog, primary, secondary)
    return runtime.services.reconcile(
        {
            "table": table,
            "row_id": row_id,
            "related_table": related_table,
            "related_row_id": related_row_id,
            "unlinked": True,
        },
    )
