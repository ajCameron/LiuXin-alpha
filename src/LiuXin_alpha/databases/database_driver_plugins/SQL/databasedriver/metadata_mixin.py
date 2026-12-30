"""
Inspect SQLite schema caches and read or update the single-row database metadata table.
"""

from __future__ import annotations

import pprint
import uuid
from collections.abc import Iterator
from contextlib import closing, contextmanager, nullcontext
from contextvars import ContextVar
from copy import deepcopy
from typing import Any, Optional, Literal

from LiuXin_alpha_plugins.api.database.backend_capabilities import BackendCapabilities
from LiuXin_alpha_plugins.api.database.driver_types import QueryConnection
from LiuXin_alpha.databases.schema_readers import schema_connection
from LiuXin_alpha_plugins.api.database.schema import PhysicalTableSpec
from LiuXin_alpha.errors import InputIntegrityError
from LiuXin_alpha_plugins.api.database.errors import DatabaseIntegrityError
from LiuXin_alpha.utils.libraries.liuxin_six import force_unicode
from LiuXin_alpha.utils.logging import default_log


from LiuXin_alpha.databases.database_driver_plugins.SQL.databasedriver._state import (
    SQLDriverMixinState,
    driver_operations,
    guards_schema_caches,
)


# Schema counters already read by this thread within schema_lookup_scope(), by driver.
_known_versions: ContextVar[dict[int, int | None] | None] = ContextVar(
    "liuxin_known_schema_versions", default=None
)


class MetadataMethodMixin(SQLDriverMixinState):
    """
    Supply schema-version-aware introspection and database metadata operations.

    The host provides primary/fresh connections, schema caches and row CRUD helpers.

    Example:
        ``driver.direct_get_tables_and_columns()`` obtains the cached schema mapping.
    """

    def direct_get_backend_capabilities(
        self, *, connection: QueryConnection | None = None
    ) -> BackendCapabilities:
        """Inspect supported SQLite facilities without completing a transaction."""
        from .physical_schema import capabilities

        with schema_connection(driver_operations(self), connection) as active:
            return capabilities(active)

    def direct_get_physical_table_spec(
        self, table: str, *, connection: QueryConnection | None = None
    ) -> PhysicalTableSpec:
        """Read uncached native schema facts on the supplied or primary handle."""
        from .physical_schema import inspect_relation

        with schema_connection(driver_operations(self), connection) as active:
            return inspect_relation(active, table)

    def direct_get_relation_type(self, name: str) -> str | None:
        """Inspect a relation without completing the caller's transaction.

        Reuse the primary connection so uncommitted schema changes are visible.
        Close only a connection acquired for this lookup; query errors propagate.
        """
        conn = getattr(self, "conn", None)
        owned = conn is None
        if conn is None:
            conn = driver_operations(self).get_connection()
        try:
            cursor = conn.execute(
                "SELECT type FROM sqlite_master "
                "WHERE name = ? COLLATE NOCASE AND type IN ('table', 'view') LIMIT 1",
                (str(name),),
            )
            try:
                row = cursor.fetchone()
                return str(row[0]) if row else None
            finally:
                cursor.close()
        finally:
            if owned:
                conn.close()

    @property
    def user_version(self) -> int | None:
        """
        Read the first PRAGMA user_version value from the primary connection.

        Example:
            ``driver.user_version`` reads SQLite's application-controlled integer
            version.


        :return: The raw PRAGMA value, normally an integer, or ``None`` if no row is
            returned.
        """
        connection = self.conn
        if connection is None:
            raise RuntimeError("The driver has no primary connection")
        for row in connection.execute("pragma user_version;"):
            return row[0]

        return None

    def direct_get_user_version(self) -> int | None:
        """
        Expose the user_version property through the driver method interface.

        Example:
            ``driver.direct_get_user_version()`` returns the same value as
            ``driver.user_version``.


        :return: The raw user-version value, normally an integer.
        """
        return self.user_version

    def direct_get_schema_version(self) -> Optional[int]:
        """Read SQLite's schema counter without repairing or closing a borrowed handle.

        Query errors propagate. Only a connection acquired for this inspection is
        closed; callers explicitly reconnect an unusable primary connection. Within
        ``schema_lookup_scope()`` the counter is read once.
        """
        known = _known_versions.get()
        if known is not None and id(self) in known:
            return known[id(self)]
        conn = getattr(self, "conn", None)
        owned = conn is None
        if conn is None:
            conn = driver_operations(self).get_connection()
        try:
            cursor = conn.execute("PRAGMA schema_version")
            try:
                row = cursor.fetchone()
                version = int(row[0]) if row else None
            finally:
                cursor.close()
        finally:
            if owned:
                conn.close()
        if known is not None:
            known[id(self)] = version
        return version

    @contextmanager
    def schema_lookup_scope(self) -> Iterator[None]:
        """Check the schema counter once while the caller keeps the schema from changing.

        Every row object checks the counter, so one search made thousands of checks.
        Use this only while holding whatever serializes schema changes, as Core does
        for a query. A change made inside the scope itself is still noticed.
        """
        if _known_versions.get() is not None:
            yield
            return
        token = _known_versions.set({})
        try:
            yield
        finally:
            _known_versions.reset(token)

    @guards_schema_caches
    def _invalidate_schema_caches(self) -> None:
        """
        Clear table/column caches, declared-type entries and the cached schema version.

        Example:
            ``driver._invalidate_schema_caches()`` forces subsequent schema reads to
            rebuild caches.


        :return: ``None``.
        """
        known = _known_versions.get()
        if known is not None:
            known.pop(id(self), None)
        self.tables = None
        self.tables_and_columns = None
        declared_types_cache = getattr(self, "_declared_types_cache", None)
        if isinstance(declared_types_cache, dict):
            declared_types_cache.clear()
        try:
            delattr(self, "_schema_version_cached")
        except Exception:
            pass

    # Either uses the data from self.tables_and_columns, or gets the data while populating it
    @guards_schema_caches
    def direct_get_tables(self, force_refresh: bool = False) -> list[str]:
        """
        Return cached table/view names, rebuilding when a known schema version changes.

        Suppress an ``_v`` name when its unsuffixed counterpart exists. The returned
        list is the cache itself. Refresh invalidates caches while preserving the
        primary connection, its pending transaction and connection-local objects.

        Example:
            ``driver.direct_get_tables(force_refresh=True)`` re-reads sqlite_master.


        :param force_refresh: Invalidate cached schema data before introspection.
        :return: The mutable list of visible table and view names.
        """
        if force_refresh:
            self._invalidate_schema_caches()

        # Ensure we have a live connection for introspection.
        connection = self.conn
        if connection is None:
            connection = self.conn = driver_operations(self).get_connection()

        # If we have cached data, verify it against schema_version.
        if self.tables is not None and not force_refresh:
            current = self.direct_get_schema_version()
            cached = getattr(self, "_schema_version_cached", None)
            if cached is not None and current is not None and cached != current:
                self._invalidate_schema_caches()

        if self.tables is None:
            # Include both tables and views. The FRBR/WEMI schema uses compatibility
            # surfaces (e.g. `titles`, `books`) implemented as views.
            stmt = "SELECT name FROM sqlite_master WHERE type IN ('table','view');"
            processed_return = []
            for row in connection.execute(stmt):
                processed_return.append(row[0])

            # If both a base view/table and its "_v" variant exist, prefer the base.
            # This avoids ambiguous row->table inference for compatibility views
            # like titles/books/identifiers.
            names = set(processed_return)
            suppressed = {n for n in names if n.endswith("_v") and n[:-2] in names}
            if suppressed:
                processed_return = [n for n in processed_return if n not in suppressed]

            self.tables = processed_return
            # Record the schema_version the cache was built against.
            self._schema_version_cached = self.direct_get_schema_version()
            return processed_return
        else:
            return self.tables

    # Todo: Not sure what normalize is intended to do...
    def direct_get_column_headings(
        self, table: str, normalize: bool = False
    ) -> list[str]:
        """
        Look up cached column names after canonicalizing the table identifier.

        Check the combined cache's schema version before using it. Unknown tables
        raise InputIntegrityError; inspection preserves the primary transaction.

        Example:
            ``driver.direct_get_column_headings("`books`")`` uses the unquoted cache
            key.


        :param table: Table or view name used for schema introspection.
        :param normalize: Accepted for callers; currently unused.
        :return: The cached column-name list.
        """
        # Todo: Only try and normalize if first try has failed
        # Normalise the input table identifier to the unquoted cache key.
        table = self._canonicalise_table_name_for_cache(table)

        try:
            return self.direct_get_tables_and_columns()[table]
        except KeyError:
            raise InputIntegrityError("table {} not found".format(table)) from None

    @staticmethod
    def _canonicalise_table_name_for_cache(table: str) -> str:
        """
        Coerce and trim a name, discard its schema prefix and remove one wrapper pair.

        Recognize brackets and symmetric quote, backslash, percent or underscore
        wrappers. This is a cache-key convenience, not an SQL parser or identifier
        validator; failed text coercion returns the input.

        Example:
            >>> MetadataMethodMixin._canonicalise_table_name_for_cache(" main.[books] ")
            'books'


        :param table: Table or view name used for schema introspection.
        :return: The canonicalized name, or the original input if coercion fails.
        """
        try:
            t = force_unicode(table)
        except Exception:
            # If coercion fails, let the caller raise the usual integrity error.
            return table
        t = t.strip()

        # If a schema prefix is present, keep only the last identifier.
        if "." in t:
            t = t.split(".")[-1].strip()

        # Bracket form: [name]
        if t.startswith("[") and t.endswith("]") and len(t) >= 2:
            return t[1:-1]

        # Single-char symmetric wrappers.
        if len(t) >= 2 and t[0] == t[-1] and t[0] in {"`", '"', "\\", "%", "_"}:
            return t[1:-1]

        return t

    @guards_schema_caches
    def direct_get_tables_and_columns(
        self, force_refresh: bool = False
    ) -> dict[str, list[str]]:
        """
        Build or reuse the table/view-to-column-list cache with schema-version checks.

        Use the primary connection for a consistent view of pending schema changes.
        Return the cache object directly; refresh preserves the connection and its
        transaction.

        Example:
            ``driver.direct_get_tables_and_columns()["books"]`` yields the books column
            names.


        :param force_refresh: Invalidate cached schema data before introspection.
        :return: The cached mapping from visible table/view names to ordered column
            lists.
        """
        # If the information is already cached, return it unless it is stale.
        if self.tables_and_columns is not None and not force_refresh:
            current = self.direct_get_schema_version()
            cached = getattr(self, "_schema_version_cached", None)
            if cached is None or current is None or cached == current:
                return self.tables_and_columns

        if force_refresh:
            self._invalidate_schema_caches()

        # Ensure we are introspecting a fresh list of tables if required.
        # Note: direct_get_tables may invalidate schema caches if it detects a
        # schema_version change, so do not initialise self.tables_and_columns
        # until *after* we have obtained the final table list.
        tables = self.direct_get_tables(force_refresh=force_refresh)

        columns = {}
        connection = self.conn
        if connection is None:
            raise RuntimeError("The driver has no primary connection")
        c = connection.cursor()
        try:
            for table in tables:
                quoted = '"' + table.replace('"', '""') + '"'
                columns[table] = [
                    row[1] for row in c.execute(f"PRAGMA table_info({quoted})")
                ]
        finally:
            c.close()
        self.tables_and_columns = columns

        # Record the schema_version the cache was built against.
        self._schema_version_cached = self.direct_get_schema_version()

        return self.tables_and_columns

    def _get_unique_column_groups(self, table: str) -> tuple[tuple[str, ...], ...]:
        """Read global unique column groups from the common physical schema facts.

        Include rowid and composite primary keys. Exclude partial/expression
        indexes, quote native names, and preserve the caller's transaction.
        Primary keys precede remaining indexes; duplicate groups are omitted.
        """
        table = self._canonicalise_table_name_for_cache(table)
        spec = self.direct_get_physical_table_spec(table)
        groups = [spec.primary_key] if spec.primary_key else []
        for index in spec.indexes:
            if (
                index.unique and index.valid and not index.partial
                and index.columns and all(column is not None for column in index.columns)
            ):
                columns = tuple(column for column in index.columns if column is not None)
                if columns not in groups:
                    groups.append(columns)
        return tuple(groups)

    def direct_get_highest_id(self, target_table: str) -> int | None:
        """
        Query the maximum ID value in a table, closing the connection after its result.

        Example:
            ``driver.direct_get_highest_id("books")`` returns ``None`` when the table is
            empty.


        :param target_table: Existing table name used in the aggregate query.
        :return: The scalar maximum ID, or ``None`` for an empty result/table.
        """
        target_table = force_unicode(target_table)
        target_table_id = driver_operations(self).direct_get_id_column(target_table)
        stmt = "SELECT max({}) FROM {};".format(target_table_id, target_table)

        conn = driver_operations(self).get_connection()
        c = conn.cursor()

        for row in c.execute(stmt):
            conn.close()
            return row[0]

        # In the case where the table has no entries
        return None

    def direct_get_record_count(self, target_table: str) -> int:
        """
        Validate a table name and count its rows, in the open transaction if there is one.

        Otherwise a fresh connection counts them and is closed; an invalid table raises
        InputIntegrityError.

        Example:
            ``driver.direct_get_record_count("books")`` returns zero for an empty books
            table.


        :param target_table: Existing table name used in the aggregate query.
        :return: The raw COUNT result, normally an integer.
        """
        if not driver_operations(self).direct_validate_existing_table_name(
            target_table
        ):
            err_str = "target_table not found in database.\n"
            err_str = default_log.log_variables(
                err_str, "ERROR", ("target_table", target_table)
            )
            raise InputIntegrityError(err_str)

        active = driver_operations(self).macros.current_transaction_connection()
        boundary = (
            nullcontext(active)
            if active is not None
            else closing(driver_operations(self).get_connection())
        )
        stmt = "SELECT COUNT(*) FROM {}".format(target_table)
        with boundary as conn, closing(conn.execute(stmt)) as cursor:
            row: Any = cursor.fetchone()
        return row[0]

    def direct_get_row_count(self, table: str) -> int:
        """
        Count rows for a trusted SQL table identifier and convert the count to int.

        This variant does not validate the identifier; it closes the connection after
        obtaining a result.

        Example:
            ``driver.direct_get_row_count("books")`` counts all rows.


        :param table: Trusted table identifier interpolated directly into SQL.
        :return: The integer row count.
        """
        conn = driver_operations(self).get_connection()
        c = conn.cursor()

        stmt = "SELECT COUNT(*) FROM {}".format(table)

        for row in c.execute(stmt):
            conn.close()
            return int(row[0])

        raise NotImplementedError("This position should never be reached")

    def direct_get_db_unique_id(self) -> Optional[str]:
        """
        Read the database identity from its sole metadata row.

        Multiple rows raise DatabaseIntegrityError. Reuse the primary connection when
        available, otherwise close the temporary handle in finally.

        Example:
            ``driver.direct_get_db_unique_id()`` reads an identity without generating
            one.


        :return: The stored identity value, or ``None`` when there are no rows or the
            value is null.
        """
        stmt = "SELECT `database_metadata_unique_id` FROM `database_metadata`"
        conn = getattr(self, "conn", None)
        owns_connection = conn is None
        if conn is None:
            conn = driver_operations(self).get_connection()
        unique_ids = []
        try:
            for row in conn.execute(stmt):
                unique_ids.append(row[0])
        finally:
            if owns_connection:
                conn.close()
        if len(unique_ids) == 0:
            return None
        elif len(unique_ids) == 1:
            return unique_ids[0]
        else:
            err_str = "Unable to return a unique database_metadata_unique_id.\n"
            err_str += "Thus database_metadata has more than one row.\n"
            err_str += "This should never happen.\n"
            err_str += "unique_ids: " + repr(unique_ids) + "\n"
            raise DatabaseIntegrityError(err_str)

    def direct_set_db_unique_id(self, force_value: str | None = None) -> bool:
        """
        Write a supplied identity or new UUID4, commit, and verify it by rereading.

        A non-null current identity updates row ID 1 without prompting. A null/missing
        identity takes the insert branch, so a pre-existing null-valued row can produce
        duplicate metadata rows. Verification failures raise DatabaseIntegrityError
        after the write commits.

        Example:
            ``driver.direct_set_db_unique_id()`` generates a UUID4 string for a suitable
            metadata table.


        :param force_value: Identity value to write; ``None`` generates a UUID4 string.
        :return: ``True`` when rereading matches the requested value.
        """
        if force_value is None:
            new_force_value = str(uuid.uuid4())
        else:
            new_force_value = force_value

        conn = driver_operations(self).get_connection()
        test_val = self.direct_get_db_unique_id()
        if test_val is not None:
            stmt = (
                "UPDATE `database_metadata` SET `database_metadata_unique_id` = ? "
                "WHERE `database_metadata_id` = 1"
            )
            conn.execute(stmt, (new_force_value,))
            conn.commit()
            conn.close()
            actual_value = self.direct_get_db_unique_id()
            if actual_value != new_force_value:
                err_str = "Attempt to change database_metadata_unique_id failed.\n"
                err_str += "new_force_value: " + repr(new_force_value) + "\n"
                err_str += "actual_value: " + repr(actual_value) + "\n"
                raise DatabaseIntegrityError(err_str)
            return True

        else:
            stmt = "INSERT into `database_metadata` (`database_metadata_unique_id`) VALUES (?)"
            conn.execute(stmt, (new_force_value,))
            conn.commit()
            conn.close()
            actual_value = self.direct_get_db_unique_id()
            if actual_value != new_force_value:
                err_str = "Attempt to change database_metadata_unique_id failed.\n"
                err_str += "new_force_value: " + repr(new_force_value) + "\n"
                err_str += "actual_value: " + repr(actual_value) + "\n"
                raise DatabaseIntegrityError(err_str)
            return True

    def _initialize_md(self) -> Literal[True]:
        """
        Ensure the metadata table contains one row, inserting a placeholder if empty.

        More than one row raises DatabaseIntegrityError; the inserted scratch value is
        the literal string ``None``.

        Example:
            ``driver._initialize_md()`` prepares the metadata row before field access.


        :return: ``True`` when exactly one row exists or was inserted.
        """
        md_rows = driver_operations(self).direct_get_all_rows("database_metadata")
        if len(md_rows) == 0:
            md_row_dict = dict()
            md_row_dict["database_metadata_scratch"] = "None"
            driver_operations(self).direct_add_simple_row_dict(md_row_dict)
            return True
        elif len(md_rows) == 1:
            return True
        else:
            err_str = "database_metadata table has more than 1 row.\n"
            err_str += "md_rows: " + pprint.pformat(md_rows) + "\n"
            raise DatabaseIntegrityError(err_str)

    def direct_write_metadata(self, md_field_name: str, md_field_value: Any) -> None:
        """
        Validate a metadata field, initialize the sole row and update its value.

        Unknown fields raise ValueError; multiple metadata rows raise
        DatabaseIntegrityError. Persistence is delegated to the row update helper.

        Example:
            ``driver.direct_write_metadata("scratch", "reviewed")`` sets the prefixed
            scratch column.


        :param md_field_name: Metadata column name, with or without the
            ``database_metadata_`` prefix.
        :param md_field_value: Value assigned to the validated metadata column.
        :return: ``None``.
        """
        md_field_name = force_unicode(deepcopy(md_field_name))

        # Check that the field name exists and can be written to
        if not md_field_name.startswith("database_metadata_"):
            n_md_field_name = "database_metadata_" + md_field_name
        else:
            n_md_field_name = md_field_name
        allowed_values = self.direct_get_column_headings("database_metadata")
        if n_md_field_name not in allowed_values:
            err_str = "Metadata cannot be written to database. - md_field_name is not recognized.\n"
            err_str = default_log.log_variables(
                err_str,
                "ERROR",
                ("md_field_name", md_field_name),
                ("n_md_field_name", n_md_field_name),
                ("md_field_value", md_field_value),
            )
            raise ValueError(err_str)

        # After this method has been run there should be one and only one row in the 'database_metadata' table
        self._initialize_md()
        md_rows = driver_operations(self).direct_get_all_rows("database_metadata")
        md_row = md_rows[0]
        md_row[n_md_field_name] = md_field_value
        driver_operations(self).direct_update_row_dict(row_dict=md_row)

    def direct_read_metadata(self, md_field_name: str) -> Any:
        """
        Read a validated metadata field, creating the placeholder row if needed.

        SQL null and values whose lowercase string is ``none`` return None. Other values
        are deep-copied. Unknown fields raise ValueError.

        Example:
            ``driver.direct_read_metadata("scratch")`` returns ``None`` for the initial
            placeholder.


        :param md_field_name: Metadata column name, with or without the
            ``database_metadata_`` prefix.
        :return: The copied field value, or ``None`` for null/none sentinels.
        """
        md_field_name = force_unicode(deepcopy(md_field_name))

        # Check that the field name exists and can be written to
        if not md_field_name.startswith("database_metadata_"):
            n_md_field_name = "database_metadata_" + md_field_name
        else:
            n_md_field_name = md_field_name
        allowed_values = self.direct_get_column_headings("database_metadata")
        if n_md_field_name not in allowed_values:
            err_str = "Metadata cannot be read from the database - md_field_name is not recognized.\n"
            err_str = default_log.log_variables(
                err_str,
                "ERROR",
                ("md_field_name", md_field_name),
                ("n_md_field_name", n_md_field_name),
            )
            raise ValueError(err_str)

        # After this method has been run there should be one and only one row in the 'database_metadata' table
        self._initialize_md()
        md_rows = driver_operations(self).direct_get_all_rows("database_metadata")
        md_row = md_rows[0]
        candidate_value = md_row[n_md_field_name]
        if candidate_value is None or str(candidate_value).lower() == "none":
            return None
        else:
            return deepcopy(candidate_value)
