"""
Cache schema-declared main-table rows with exact value indexes and bounded repair.

Loaded rows are deep-copied and ordered by integer ID. Secondary indexes
use Python hash/equality. Legacy writes call the driver and then refresh
selected IDs or evict deleted entries; they do not refresh relation fields
or provide an encompassing transaction.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.single_table_api import (
    StorageCacheSingleTableAPI as _DefaultStorageCacheSingleTableAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.database_api.database_api import DatabaseAPI

import bisect
from collections import defaultdict
from copy import deepcopy
from typing import (
    Any,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    Optional,
    Sequence,
    cast,
    override,
)

from LiuXin_alpha_plugins.api.database.schema import StorageTableSpec

from LiuXin_alpha.caches.api.storage_cache_api.contracts import (
    StorageCacheSingleTableAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    TableMetadata,
)
from LiuXin_alpha.caches.cache_plugins.schema_backed.common import (
    _column_type_map,
    _copy_row,
    _copy_value,
    _current_rows,
    _default_value_column,
    _ensure_db,
)
from LiuXin_alpha.caches.cache_plugins.schema_backed.first_use import (
    FEW_ROWS,
    ReadOnFirstUse,
    keep_answers,
    known_rows,
)
from LiuXin_alpha.caches.cache_plugins.schema_backed.search_copies import (
    ColumnCopies,
)
from LiuXin_alpha.databases.row import Row


class SchemaBackedMainTableCache(ReadOnFirstUse, _DefaultStorageCacheSingleTableAPI):
    """
    Own one main table's row snapshots, ID order and column value indexes.

    Construction retains a schema/database without loading rows. Full reads
    keep duplicate IDs in row order while the ID dictionary stores the last
    row for each ID. Normal operation expects unique database identities.

    Bounded refresh patches individual rows and index buckets. Snapshot
    getters return deep copies, while column lists share stored value objects.
    Callers own database transactions and coordination with related caches.

    Example:
        After loading IDs 3 and 1, row_ids is (1, 3) and get_values_for follows that order.
    """

    spec: StorageTableSpec
    _ROW_STATE = ("_rows_by_id", "_row_order", "_value_indexes")
    _rows_by_id: dict[int, dict[str, Any]]
    _row_order: list[int]
    _value_indexes: dict[str, dict[Any, set[int]]]

    def __init__(self, spec: StorageTableSpec, db: DatabaseAPI) -> None:
        """
        Attach schema/table metadata and allocate empty row and index state.

        No rows are read or schema validity checked. Column headings and types
        are later derived from the retained specification rather than copied here.

        Example:
            A newly constructed table has row_ids == () before read.


        :param spec: Table specification retained by reference.
        :param db: Database reference retained by the base table API.
        :return: None; sets main-table metadata and unloaded empty dictionaries/list.
        """

        metadata = TableMetadata(
            table_name=spec.name,
            main_table=True,
            is_interlink=False,
            is_intralink=False,
        )
        super().__init__(table=spec.name, db=db, metadata=metadata)
        self.spec = spec
        self._rows_by_id = {}
        self._row_order = []
        self._value_indexes = {}
        self._loaded = False
        self._answers: dict[int, dict[str, Any] | None] = {}
        self._copies = ColumnCopies()

    @override
    def forget_copies(self) -> None:
        """
        Forget the columns copied for searches.

        Example:
            ``table.forget_copies()`` makes the next search read its columns again.


        :return: None.
        """

        self._copies = ColumnCopies()

    @override
    def forget_answers(self) -> None:
        """
        Forget the rows which were read one at a time.

        Example:
            ``table.forget_answers()`` makes the next ``get_row`` ask the database.


        :return: None.
        """

        self._answers = {}

    def gather(self, row_ids: Iterable[int]) -> None:
        """
        Read some rows together, if they aren't in memory, ready to be asked for singly.

        Example:
            ``works.gather(page_ids)`` makes one query of what would be fifty. Asked for
            most of a library, it reads the whole table.


        :param row_ids: Row IDs about to be used.
        :return: None.
        """

        if not self.rows_deferred:
            return
        wanted = [int(row_id) for row_id in row_ids]
        if len(wanted) > FEW_ROWS:
            self.hold_rows()
        else:
            keep_answers(self, self._answers, wanted, self._read_some)

    def _read_some(self, row_ids: Collection[int]) -> dict[int, dict[str, Any] | None]:
        """Read rows by ID from the database, answering None for those not there."""
        answers: dict[int, dict[str, Any] | None] = dict.fromkeys(row_ids)
        for row in self._rows_with(self.id_column, row_ids):
            answers[int(row[self.id_column])] = row
        return answers

    def _rows_with(
        self, column: str, values: Collection[Any]
    ) -> Iterator[dict[str, Any]]:
        """Read the rows holding some values from the database."""
        return known_rows(
            _ensure_db(self.db),
            self.table,
            self.column_headings,
            column,
            values,
            id_column=self.id_column,
        )

    def _stored_row(self, row_id: int) -> dict[str, Any] | None:
        """Give one row without copying it, from memory or else from the database."""
        if self.rows_deferred:
            self.gather((row_id,))
            return self._answers[row_id]
        return self._rows_by_id.get(row_id)

    @property
    def id_column(self) -> str:
        """
        Expose the ID column declared by this table specification.

        Example:
            A schema declaring id_column="book_id" reports book_id.


        :return: Declared ID column name without a database lookup.
        :raises RuntimeError: The specification has no ID column.
        """

        if self.spec.id_column is None:
            raise RuntimeError(f"Table {self.table!r} does not expose an id column")
        return self.spec.id_column

    @property
    def _id_column(self) -> str | None:
        """Name the ID column as link views do, so that either can be read alike."""
        return self.spec.id_column

    @property
    def default_value_column(self) -> Optional[str]:
        """
        Choose the first non-bookkeeping column with an ID fallback.

        Example:
            A table containing only its identity column uses that column as its
            default value column.


        :return: Value column selected by _default_value_column, or None when no fallback exists.
        """

        return _default_value_column(self.spec)

    @property
    def row_ids(self) -> tuple[int, ...]:
        """
        Copy the current ordered row identities into a tuple.

        No refresh or readiness check is performed. Bounded insertion assumes
        this order remains sorted; ordinary database tables supply unique IDs.

        Example:
            An unloaded table returns (), while a full load of IDs 3 and 1 returns (1, 3).


        :return: Tuple of integer IDs, including duplicates retained by a full load.
        """

        return tuple(self._row_order)

    @property
    def column_headings(self) -> list[str]:
        """
        List column names in the retained schema's declaration order.

        Example:
            An empty table can still report headings such as ["id", "title"].


        :return: New list of column names, independent of whether rows were loaded.
        """

        return [col.name for col in self.spec.columns]

    @property
    def column_types(self) -> dict[str, str]:
        """
        Map declared column names to schema type descriptions.

        Example:
            A column with neither declared type nor affinity reports UNKNOWN.


        :return: New dict using declared type, affinity fallback or UNKNOWN.
        """

        return _column_type_map(self.spec)

    def _row_from_snapshot(self, row_dict: Mapping[str, Any]) -> Row:
        """
        Wrap a deep-copied main-table payload in a read-only database Row.

        Copy the mapping and recursively copy its contents before Row construction.
        Row validation and copying failures propagate; this does not insert a row.

        Example:
            Changing a nested container in the original cached payload does not change
            the independently copied payload supplied to the returned Row.


        :param row_dict: Mapping of main-table column values.
        :return: Read-only Row attached to the current database, with an independent payload.
        """

        return Row(
            database=self._require_attachment(),
            row_dict=_copy_row(row_dict),
            read_only=True,
        )

    def _index_for(self, column: str) -> dict[Any, set[int]]:
        """
        Find row IDs by one column's values, building the index when first asked.

        Most columns are never searched, and an index costs more memory than the rows
        it covers. Once built, row changes keep it up to date.

        Example:
            Two rows with title "Dune" share one value bucket containing both IDs.


        :param column: Column to search.
        :return: The live index; callers copy what they return.
        :raises KeyError: The table is not loaded, or has no such column.
        :raises TypeError: A cached value of the column is unhashable.
        """

        index = self._value_indexes.get(column)
        if index is None:
            self._require_column(column)
            index = {}
            for row_id in self._row_order:
                value = self._rows_by_id[row_id].get(column)
                index.setdefault(value, set()).add(row_id)
            self._value_indexes[column] = index
        return index

    def _require_column(self, column: str) -> None:
        """
        Refuse a column which this table does not have, or has not loaded.

        :param column: Column name to check.
        :return: None when the column can be read.
        :raises KeyError: The table is not loaded, or has no such column.
        """

        if not self._loaded or column not in self.column_headings:
            raise KeyError(column)

    def _replace_rows(self, row_dicts: Sequence[Mapping[str, Any]]) -> None:
        """
        Deep-copy identified rows, sort their IDs and drop all value indexes.

        Skip rows with a None/missing ID and convert others with int. Sort by ID
        then input position, retaining duplicate IDs in _row_order while the last
        payload wins _rows_by_id. Indexes are built again when next searched.

        Example:
            Duplicate ID 7 rows retain two positions, both resolving to the last
            ID-7 payload through the row dictionary.


        :param row_dicts: Row mappings copied before identity extraction.
        :return: None; replaces row state and sets _loaded true on success.
        """

        rows_by_id: dict[int, dict[str, Any]] = {}
        ordered_ids: list[int] = []

        sortable = []
        for index, row_dict in enumerate(row_dicts):
            row_copy = _copy_row(row_dict)
            row_id = row_copy.get(self.id_column)
            if row_id is None:
                continue
            sortable.append((int(row_id), index, row_copy))

        sortable.sort(key=lambda item: (item[0], item[1]))

        for row_id, _index, row_copy in sortable:
            rows_by_id[int(row_id)] = row_copy
            ordered_ids.append(int(row_id))

        self._rows_by_id = rows_by_id
        self._row_order = ordered_ids
        self._value_indexes = {}
        self._loaded = True
        self.forget_copies()

    def read(self, db: DatabaseAPI | None) -> None:
        """
        Attach the selected database and replace snapshots from all physical rows.

        Retain the selected database before fetching rows. Prefer
        driver_wrapper.get_all_rows; an AttributeError from that call selects
        db.get_all_rows(iterator_return=False) and extracts each Row.row_dict.
        Other errors propagate. Copying/indexing happens in _replace_rows, outside
        the fallback handler, and can leave partial replacement state.

        Example:
            ``table.read(None)`` refreshes the current attachment; supplying another
            database changes which connection supplies the rows.


        :param db: Database override; None reuses the current attachment.
        :return: None; loads ordered row dictionaries and exact column-value indexes.
        :raises RuntimeError: No explicit or attached database is available.
        """

        db = _ensure_db(self.db, db)
        self.db = db
        try:
            row_dicts = db.driver_wrapper.get_all_rows(self.table)
        except AttributeError:
            rows = db.get_all_rows(self.table, iterator_return=False)
            row_dicts = [cast(dict[str, Any], row.row_dict) for row in rows]
        self._replace_rows(row_dicts)

    def take_rows(self, row_dicts: Sequence[Mapping[str, Any]]) -> None:
        """
        Hold rows which have been read elsewhere as every row of this table.

        Example:
            ``table.take_rows([{"work_id": 7}])`` leaves the table holding Work 7 alone.


        :param row_dicts: All the table's rows.
        :return: None.
        """

        self._replace_rows(row_dicts)

    def reload(self, db: DatabaseAPI | None) -> None:
        """
        Delegate a complete table replacement to read.

        Example:
            Reload after an external change to rebuild every row snapshot and value bucket.


        :param db: Database override; None selects the current table attachment.
        :return: None; reloads all rows and indexes using read's fallback/error behavior.
        """

        self.read(db=db)

    def linked_to(self) -> Iterable[str]:
        """
        Expose endpoint table names declared by the stored schema.

        Example:
            A schema naming covers and tags returns those names in its declared order.


        :return: Tuple of linked table names, without discovering current database links.
        """

        return tuple(self.spec.linked_tables)

    def get_values_for(self, column: str) -> Sequence[Any]:
        """
        List one indexed column's values in cached row order.

        Column presence is checked before row traversal.
        Missing keys in a stored row contribute None.

        Example:
            A column declared in the schema still raises before the first read.


        :param column: Column of this table.
        :return: New list of row values, including None and repeated IDs; elements are shared.
        :raises KeyError: The table is not loaded, or has no such column.
        """

        self._require_column(column)
        return [self._rows_by_id[row_id].get(column) for row_id in self._row_order]

    def get_unique_values(self, column: str) -> set[Any]:
        """
        Copy the value-index keys for one column.

        Example:
            Distinct Unicode normalization forms remain distinct keys when Python equality differs.


        :param column: Column of this table.
        :return: New set of distinct values using Python hash/equality.
        :raises KeyError: The table is not loaded, or has no such column.
        """

        return set(self._index_for(column))

    def get_ids_for_value(self, column: str, value: Any) -> set[int]:
        """
        Look up row IDs using exact Python value-index equality.

        Deduplicate repeated IDs from the value bucket. Do not normalize text or
        coerce lookup values to str; dictionary hashing/equality defines matching.

        Example:
            A column with two rows sharing the same title returns both row IDs.


        :param column: Column whose value index should be searched.
        :param value: Hashable lookup value passed unchanged, despite the string annotation.
        :return: New set of matching integer IDs, empty for a known column with no match.
        :raises KeyError: The table is not loaded, or has no such column.
        :raises TypeError: The lookup value is unhashable.
        """

        if self.rows_deferred and self._can_find(column, value):
            # The database may compare text more loosely than Python does.
            found: dict[int, dict[str, Any] | None] = {
                int(row[self.id_column]): row
                for row in self._rows_with(column, (value,))
                if row[column] == value
            }
            keep_answers(self, self._answers, found, lambda missing: found)
            return set(found)
        return set(self._index_for(column).get(value, ()))

    def _can_find(self, column: str, value: Any) -> bool:
        """
        Tell whether the database finds every row whose value equals this one.

        It does for text in a text column and whole numbers in an integer one. Anything
        else is looked up among the rows themselves, by Python's equality.
        """
        self._require_column(column)
        if value is None:
            return True
        declared = (self.column_types.get(column) or "").upper()
        if type(value) is str:
            return "CHAR" in declared or "TEXT" in declared
        return type(value) is int and "INT" in declared and -(2**63) <= value < 2**63

    def get_col_value_from_id(self, table_id: int) -> Any:
        """
        Read a default-column value from a deep-copied row snapshot.

        Resolve and copy the row before choosing the default column. Missing
        column keys return None; the schema helper can fall back to the ID column.

        Example:
            A table whose default column is title returns the copied title value.


        :param table_id: Requested row identity passed to get_row_snapshot.
        :return: Default-column value, or the complete snapshot dict when no default exists.
        :raises KeyError: The requested row ID is absent from the cache.
        """

        row_dict = self.get_row_snapshot(table_id)
        default_column = self.default_value_column
        if default_column is None:
            return row_dict
        return row_dict.get(default_column)

    def has_id(self, table_id: int) -> bool:
        """
        Test an integer-converted ID against the cached row dictionary.

        Example:
            Once every row is held, a row added externally remains absent until a
            refresh. Before that, the database is asked.


        :param table_id: Requested row ID converted with int.
        :return: True if the ID is present.
        """

        return self._stored_row(int(table_id)) is not None

    def get_row_snapshot(self, table_id: int) -> dict[str, Any]:
        """
        Deep-copy the complete cached payload for one row identity.

        A duplicate loaded ID resolves to its last stored payload. The database is
        read only if the rows aren't held; no field dependency is refreshed.

        Example:
            Changing a nested value in the returned snapshot leaves cached row data intact.


        :param table_id: Requested row identity converted with int.
        :return: Independent dictionary including stored keys outside schema headings.
        :raises KeyError: The integer row ID is absent from the cached dictionary.
        """

        row = self._stored_row(int(table_id))
        if row is None:
            raise KeyError(int(table_id))
        return _copy_row(row)

    def search_columns(
        self, columns: Collection[str]
    ) -> Mapping[str, Mapping[int, Any]] | None:
        """
        Give some whole columns for a search, copying those not copied before.

        Callers must not change or keep them.

        Example:
            ``works.search_columns(["work_title"])["work_title"][7]`` is a Work's title.


        :param columns: Columns of this table.
        :return: Each column's values by row ID, without empty ones; or None in a view
            which holds only the rows that one query asked for.
        """

        missing = self._copies.missing(columns)
        if missing:
            source = self._row_source
            if self.rows_deferred and source is not None:
                read = list(dict.fromkeys([self.id_column, *missing]))
                found = dict(
                    zip(read, source.read_columns(self, read), strict=True)
                )
                ids: Collection[int] = found[self.id_column]
            else:
                rows = self._rows_by_id
                ids = rows.keys()
                found = {
                    name: [row.get(name) for row in rows.values()] for name in missing
                }
            for name in missing:
                self._copies.add(name, ids, found[name])
        return self._copies.columns

    def get_cell(self, table_id: int, column: str) -> Any:
        """
        Copy one value of a cached row, without copying the rest of the row.

        Example:
            ``works.get_cell(7, "work_title")`` returns ``"Dune"``.


        :param table_id: Row ID converted with int.
        :param column: Column to read.
        :return: The value, or None when the row has no such column.
        :raises KeyError: There is no such row.
        """

        row = self._stored_row(int(table_id))
        if row is None:
            raise KeyError(int(table_id))
        return _copy_value(row.get(column))

    def get_row(self, table_id: int) -> Row:
        """
        Wrap the selected main-table snapshot as a deep-copied read-only Row.

        Example:
            Use this when a caller expects the database Row interface instead of
            a plain snapshot dictionary.


        :param table_id: Row identity resolved by get_row_snapshot.
        :return: Read-only Row attached to the database with an independent copied payload.
        :raises KeyError: The row ID is not present in the cache.
        """

        return self._row_from_snapshot(self.get_row_snapshot(table_id))

    def _normalize_row_payload(
        self,
        table_id_val_map: Mapping[int, Any],
        target_column: Optional[str],
    ) -> dict[int, dict[str, Any]]:
        """
        Convert ID-keyed scalar or mapping updates into physical row dictionaries.

        Choose a non-None target column before processing any entries, even when
        every value is a mapping or input is empty. Deep-copy mapping payloads and
        overwrite their ID column with the converted key. Scalar payloads retain the
        value reference under the chosen column. Keys that convert to the same ID
        overwrite earlier payloads. If chosen column equals the ID column, the scalar
        value overwrites the identity entry in that payload.

        Example:
            An update keyed by 7 with payload {"id": 99, "title": "Dune"} stores
            id=7 in the normalized mapping payload.


        :param table_id_val_map: Mapping of integer-convertible IDs to scalar values or column mappings.
        :param target_column: Truthy explicit scalar target column, otherwise the default value column.
        :return: Dict keyed by converted integer ID with one payload dict per surviving key.
        :raises RuntimeError: No target/default value column exists, or a needed ID column is absent.
        """

        payloads: dict[int, dict[str, Any]] = {}
        chosen_column = target_column or self.default_value_column
        if chosen_column is None:
            raise RuntimeError(
                f"Table {self.table!r} has no sensible default value column"
            )

        for table_id, value in table_id_val_map.items():
            row_id = int(table_id)
            if isinstance(value, Mapping):
                payload = deepcopy(dict(value))
                payload[self.id_column] = row_id
            else:
                payload = {self.id_column: row_id, chosen_column: value}
            payloads[row_id] = payload
        return payloads

    def _refresh_ids(self, table_ids: Iterable[int]) -> None:
        """
        Read and repair only the selected database rows and their index buckets.

        Require the table's current database before ID conversion, including for
        empty input. Read every ID together, then for each remove old value-index entries
        and reindex a surviving row or evict an absent one. A table whose rows are not
        held only forgets what it was told of these. Insert new IDs
        with bisect into sorted row order. No full scan or field refresh is performed.

        The load flag is unchanged. Iteration order follows a set, and failures can
        leave some rows repaired or indexes partially changed. Deletion removes one
        row-order occurrence, assuming identities were unique in the source table.

        Example:
            Refreshing {7} after a title edit reads row 7 and updates its old/new
            title buckets without reloading unrelated rows.


        :param table_ids: Row IDs consumed into a deduplicated integer set.
        :return: None; inserts/replaces present rows and evicts cached rows missing from the database.
        """

        db = _ensure_db(self.db)
        changed = {int(value) for value in table_ids}
        if self.rows_deferred:
            for row_id in changed:
                self._answers.pop(row_id, None)
            if self._copies.columns:
                self.gather(changed)
                for row_id in changed:
                    self._copies.repair(row_id, self._stored_row(row_id))
            return
        current = _current_rows(db, self.table, changed)
        for row_id in changed:
            old_row = self._rows_by_id.get(row_id)
            new_row = current.get(row_id)
            self._copies.repair(row_id, new_row)
            if new_row is None:
                if old_row is None:
                    continue
                self._remove_row_from_indexes(row_id, old_row)
                self._rows_by_id.pop(row_id, None)
                self._row_order.remove(row_id)
                continue
            if old_row is not None:
                self._remove_row_from_indexes(row_id, old_row)
            else:
                bisect.insort(self._row_order, row_id)
            self._rows_by_id[row_id] = new_row
            self._add_row_to_indexes(row_id, new_row)

    def _remove_row_from_indexes(
        self,
        row_id: int,
        row: Mapping[str, Any],
    ) -> None:
        """
        Discard one row ID from buckets for its previous column values.

        Visit columns with an index only. Row storage and ordering are not changed here.

        Example:
            Removing the last owner of title "Dune" also removes that title bucket.


        :param row_id: Row identity converted with int when removing membership.
        :param row: Previous payload whose missing column keys are treated as None.
        :return: None; removes emptied value buckets and ignores absent buckets.
        """

        for column, index in self._value_indexes.items():
            value_ids = index.get(row.get(column))
            if value_ids is None:
                continue
            value_ids.discard(int(row_id))
            if not value_ids:
                index.pop(row.get(column), None)

    def _add_row_to_indexes(
        self,
        row_id: int,
        row: Mapping[str, Any],
    ) -> None:
        """
        Add one row ID to the current value bucket of each column with an index.

        No row storage or ordering is changed here; values must be hashable.
        A later unhashable column can fail after earlier buckets were updated.

        Example:
            A row with no title key is indexed under None for the title column.


        :param row_id: Row identity converted with int before adding membership.
        :param row: New payload whose missing column keys are indexed as None.
        :return: None; adds set entries to the indexes built so far.
        """

        for column, index in self._value_indexes.items():
            index.setdefault(row.get(column), set()).add(int(row_id))

    def create(
        self,
        table_id_val_map: Mapping[int, Any],
        db: DatabaseAPI | None,
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Write normalized row creations then refresh selected IDs.

        The write helper selects its database locally without changing self.db.
        The cache hook uses self.db, so an explicit write override can differ from
        the refresh database. No transaction or relation-field refresh is added;
        earlier writes can survive later write or cache-repair failures.

        Example:
            A one-row insert refreshes that owner ID instead of rereading every table row.


        :param table_id_val_map: Mapping of IDs to scalar values or column mappings.
        :param db: Database override used for writes; None selects the table attachment.
        :param target_column: Truthy scalar target column, otherwise the default value column.
        :param allow_case_change: Compatibility flag ignored by creation.
        :return: None; after writes succeed, repairs input IDs from the table's attached database.
        """

        del allow_case_change
        self._create_to_db(table_id_val_map, db, target_column=target_column)
        self._create_to_cache(table_id_val_map, target_column=target_column)

    def _create_to_cache(
        self,
        table_id_val_map: Mapping[int, Any],
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Refresh the input mapping's IDs from the table's attached database.

        No scalar payload is copied directly into the cache. Even an empty
        mapping requires a database through _refresh_ids.

        Example:
            Driver-assigned data is observed by rereading the supplied IDs after a write.


        :param table_id_val_map: Mapping whose keys select rows; values are ignored.
        :param target_column: Unused compatibility target-column hint.
        :param allow_case_change: Unused compatibility case-change hint.
        :return: None; delegates mapping keys to bounded _refresh_ids.
        """

        del target_column, allow_case_change
        self._refresh_ids(table_id_val_map.keys())

    def _create_to_db(
        self,
        table_id_val_map: Mapping[int, Any],
        db: DatabaseAPI | None,
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Insert each normalized row payload without refreshing or reattaching the cache.

        Ignore allow_case_change. Resolve an explicit/current database locally,
        normalize every payload, then insert in mapping order. Do not save an explicit
        database override on self until a later read. Driver-returned identities are
        ignored and partial inserts are not rolled back here.

        Example:
            An empty mapping can still fail target-column normalization before any
            insert is attempted.


        :param table_id_val_map: Mapping of row IDs to scalar values or column mappings.
        :param db: Database override; None uses the current attachment.
        :param target_column: Truthy scalar target column, otherwise the default value column.
        :param allow_case_change: Whether case-only scalar text changes are allowed; create ignores this flag.
        :return: None; calls driver add_row for each normalized payload.
        """

        del allow_case_change
        db = _ensure_db(self.db, db)
        payloads = self._normalize_row_payload(table_id_val_map, target_column)
        for payload in payloads.values():
            db.driver_wrapper.add_row(payload)

    def update(
        self,
        table_id_val_map: Mapping[int, Any],
        db: DatabaseAPI | None,
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Write normalized row updates then refresh selected IDs.

        The write helper selects its database locally without changing self.db.
        The cache hook uses self.db, so an explicit write override can differ from
        the refresh database. No transaction or relation-field refresh is added;
        earlier writes can survive later write or cache-repair failures.

        Example:
            A one-row update refreshes that owner ID instead of rereading every table row.


        :param table_id_val_map: Mapping of IDs to scalar values or column mappings.
        :param db: Database override used for writes; None selects the table attachment.
        :param target_column: Truthy scalar target column, otherwise the default value column.
        :param allow_case_change: True permits scalar case-only string changes relative to cached values.
        :return: None; after writes succeed, repairs input IDs from the table's attached database.
        """

        self._update_db(
            table_id_val_map,
            db,
            target_column=target_column,
            allow_case_change=allow_case_change,
        )
        self._update_cache(
            table_id_val_map,
            target_column=target_column,
            allow_case_change=allow_case_change,
        )

    def _update_cache(
        self,
        table_id_val_map: Mapping[int, Any],
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Refresh the input mapping's IDs from the table's attached database.

        No scalar payload is copied directly into the cache. Even an empty
        mapping requires a database through _refresh_ids.

        Example:
            Driver-assigned data is observed by rereading the supplied IDs after a write.


        :param table_id_val_map: Mapping whose keys select rows; values are ignored.
        :param target_column: Unused compatibility target-column hint.
        :param allow_case_change: Unused compatibility case-change hint.
        :return: None; delegates mapping keys to bounded _refresh_ids.
        """

        del target_column, allow_case_change
        self._refresh_ids(table_id_val_map.keys())

    def _update_db(
        self,
        table_id_val_map: Mapping[int, Any],
        db: DatabaseAPI | None,
        target_column: Optional[str] = None,
        allow_case_change: bool = False,
    ) -> None:
        """
        Apply mapping merges or scalar column updates through the selected driver.

        Normalize all payloads, then index the original input mapping using each
        converted integer ID to decide the branch. String keys accepted during
        normalization can therefore raise KeyError at this later lookup.

        Mapping updates fetch the current database Row, reject absence, deep-copy it,
        merge the normalized payload and call update_row. Scalar updates compare
        against the cached column value when the ID is cached; with allow_case_change
        false, equal lowercase string forms skip the driver write. Other scalars use
        update_column without a prior database existence check. No transaction or
        rollback is added, and earlier writes can survive a later error.

        Example:
            With cached title "Dune", scalar "DUNE" is skipped by default; a mapping
            payload containing title="DUNE" still follows the full-row update branch.


        :param table_id_val_map: Mapping of row IDs to scalar values or column mappings.
        :param db: Database override; None uses the current attachment.
        :param target_column: Truthy scalar target column, otherwise the default value column.
        :param allow_case_change: True permits scalar case-only changes; mapping updates ignore this flag.
        :return: None; writes accepted updates without refreshing cached rows or changing self.db.
        :raises KeyError: A normalized integer key is absent from the original mapping or a mapping-update row is missing.
        """

        db = _ensure_db(self.db, db)
        payloads = self._normalize_row_payload(table_id_val_map, target_column)
        chosen_column = target_column or self.default_value_column

        for row_id, payload in payloads.items():
            if isinstance(table_id_val_map[row_id], Mapping):
                current = db.get_row_from_id(self.table, row_id)
                if current is None:
                    raise KeyError(f"No such row in {self.table!r}: {row_id}")
                merged = deepcopy(cast(dict[str, Any], current.row_dict))
                merged.update(payload)
                db.driver_wrapper.update_row(merged)
                continue

            if chosen_column is None:
                raise RuntimeError(
                    f"Table {self.table!r} has no sensible default value column"
                )

            stored = self._stored_row(row_id)
            current_value = None if stored is None else stored.get(chosen_column)

            new_value = payload.get(chosen_column)
            if (
                not allow_case_change
                and isinstance(current_value, str)
                and isinstance(new_value, str)
                and current_value.lower() == new_value.lower()
            ):
                continue

            db.driver_wrapper.update_column(
                self.table, row_id, chosen_column, new_value
            )

    def delete(
        self,
        table_ids: Iterable[int],
        db: DatabaseAPI | None,
    ) -> None:
        """
        Delete physical rows, then evict selected IDs and rebuild local value indexes.

        Pass the same iterable to both phases. A one-shot iterator consumed by
        the database helper can leave no IDs for cache eviction, so callers needing
        both effects should supply a reusable collection. No attachment change,
        transaction or related-field refresh is added.

        Example:
            A set {7} is available to both phases, allowing the cached row and its
            value memberships to be removed after the physical deletion.


        :param table_ids: ID iterable consumed separately by database deletion and cache eviction.
        :param db: Database override for deletion; None selects the current attachment.
        :return: None; performs driver deletion before local eviction without a database reload.
        """

        self._delete_from_db(table_ids, db)
        self._delete_from_cache(table_ids)

    def _delete_from_cache(self, table_ids: Iterable[int]) -> None:
        """
        Evict selected cached rows and rebuild indexes from the survivors.

        This does not query or modify the database and does not reset _loaded.
        Even empty input rebuilds indexes. Index failures can follow row eviction.

        Example:
            Evicting ID 7 removes every occurrence of 7 retained in row order.


        :param table_ids: Row IDs consumed into a deduplicated integer set.
        :return: None; removes all selected ID occurrences from rows/order and rebuilds indexes.
        """

        deleted = {int(table_id) for table_id in table_ids}
        for row_id in deleted:
            self._copies.repair(row_id, None)
        if self.rows_deferred:
            for row_id in deleted:
                self._answers.pop(row_id, None)
            return
        self._rows_by_id = {
            row_id: row_dict
            for row_id, row_dict in self._rows_by_id.items()
            if row_id not in deleted
        }
        self._row_order = [
            row_id for row_id in self._row_order if row_id not in deleted
        ]
        self._value_indexes = {}

    def _delete_from_db(self, table_ids: Iterable[int], db: DatabaseAPI | None) -> None:
        """
        Delete a deduplicated integer-ID set through the selected database driver.

        Resolve the database before consuming IDs. No cache refresh or attachment
        change occurs here, and conversion/driver failures propagate.

        Example:
            Repeated IDs [7, 7] produce one deletion selector; an empty iterable
            issues no driver delete call.


        :param table_ids: ID iterable consumed into a set with int conversion.
        :param db: Database override; None uses the current attachment.
        :return: None; calls delete_by_id only for a nonempty set.
        """

        db = _ensure_db(self.db, db)
        ids = {int(table_id) for table_id in table_ids}
        if ids:
            db.driver_wrapper.delete_by_id(self.table, ids)


__all__ = ["SchemaBackedMainTableCache"]
