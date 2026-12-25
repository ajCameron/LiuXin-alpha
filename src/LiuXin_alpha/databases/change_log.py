"""
Record every changed catalogue row in the same transaction as the change.

The ``catalog_changes`` log lets a cache refresh only the rows that changed,
instead of reloading every table after each write. AFTER triggers on each
catalogue table append one entry per inserted, updated or deleted row. Entries
therefore commit or roll back with their change and cannot disagree with the
data. They include trigger side effects, foreign-key cascades, and writers in
other processes or outside LiuXin's database layer: the triggers use only
standard SQL, so they ask nothing of a writer beyond the catalogue's own index
functions.

Entries hold identities, not values; a reader re-reads current rows by ID.
Updates and deletes also keep the old row's identity columns (its ID, its
``*_id`` columns and its foreign-key columns), so a removed link still names
both of its ends. The log is kept as the catalogue's history: nothing prunes it.

The log is an optional helper. New catalogues are created with it; existing
ones add it with :func:`install`, which the caller runs inside its own write
transaction. Opening a catalogue never installs it.

Not logged, so callers must detect them separately:

- DDL, such as creating or dropping a custom field's tables;
- rows SQLite deletes through ``REPLACE`` conflict resolution, which fires no
  delete trigger while recursive triggers are off. LiuXin does not write
  catalogue tables that way.

PostgreSQL assigns ``change_id`` before commit, so entries can become visible
out of ``change_id`` order. Each entry also records its transaction ID, and a
reader's cursor is the oldest transaction still running when it last read; see
:func:`read_changes`.
"""

from __future__ import annotations

import hashlib
import json
import time
import uuid
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from LiuXin_alpha_plugins.api.database.driver_types import RowSQLConnection

LOG_TABLE = "catalog_changes"
METADATA_TABLE = "catalog_changes_metadata"
# Columns follow the catalogue's convention of table-prefixed, globally unique names,
# which column-to-table lookups rely on.
CHANGE_ID = "catalog_change_id"
CHANGE_TABLE = "catalog_change_table"
CHANGE_ROW_ID = "catalog_change_row_id"
CHANGE_OPERATION = "catalog_change_operation"
CHANGE_OLD_IDS = "catalog_change_old_ids"
CHANGE_TXID = "catalog_change_txid"
CHANGE_CREATED_MS = "catalog_change_created_ms"
METADATA_KEY = "catalog_changes_metadata_key"
METADATA_VALUE = "catalog_changes_metadata_value"
_INSERT_COLUMNS = (
    f"({CHANGE_TABLE}, {CHANGE_ROW_ID}, {CHANGE_OPERATION}, {CHANGE_OLD_IDS}, "
    f"{CHANGE_CREATED_MS})"
)
_READ_COLUMNS = (
    f"{CHANGE_ID}, {CHANGE_TABLE}, {CHANGE_ROW_ID}, {CHANGE_OPERATION}, {CHANGE_OLD_IDS}"
)
SCHEMA_VERSION = 1
OPERATIONS = ("insert", "update", "delete", "truncate")
_TRIGGER_PREFIX = "liuxin_c_"
_ROW_OPERATIONS = ("insert", "update", "delete")
_INTEGER_TYPES = frozenset({"integer", "int", "bigint", "smallint"})
_SQLITE_NOW_MS = "CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)"
_POSTGRES_NOW_MS = "CAST(EXTRACT(EPOCH FROM clock_timestamp()) * 1000 AS BIGINT)"


class ChangeLogUnavailable(RuntimeError):
    """
    The log cannot bring a reader up to date, so the reader must reload in full.

    Raised when the log is absent, was reinstalled since the cursor was taken,
    or holds more pending entries than the reader asked to handle.

    Example:
        >>> isinstance(ChangeLogUnavailable("catalog_changes is not installed"), RuntimeError)
        True
    """


@dataclass(frozen=True)
class TableShape:
    """
    The columns a table's triggers record.

    Example:
        >>> TableShape("tags", "tag_id", ("tag_id",)).id_column
        'tag_id'


    :param name: Physical table name.
    :param id_column: Single integer primary-key column, or None when the table has
        none; its entries then carry no row ID and mean "this table changed".
    :param identity_columns: Columns copied into ``old_ids`` for updates and deletes.
    """

    name: str
    id_column: str | None
    identity_columns: tuple[str, ...]


@dataclass(frozen=True)
class ChangeEntry:
    """
    One logged row change.

    Example:
        >>> ChangeEntry(7, "tag_work_links", 3, "delete", {"tag_work_link_tag_id": 2}).row_id
        3


    :param change_id: Position in the log.
    :param table: Physical table changed.
    :param row_id: Row changed, or None when the table has no integer ID or was
        truncated; either means the whole table must be treated as changed.
    :param operation: ``insert``, ``update``, ``delete`` or ``truncate``.
    :param old_ids: For updates and deletes, the old row's identity columns.
    """

    change_id: int
    table: str
    row_id: int | None
    operation: str
    old_ids: Mapping[str, Any] | None = None


@dataclass(frozen=True)
class ChangeCursor:
    """
    How far a reader has applied the log.

    On SQLite ``position`` is the last applied ``change_id``. On PostgreSQL it is
    the oldest transaction ID still running at the last read, and ``seen`` holds
    the entries at or above it that were already returned, so they are not
    returned again.

    Example:
        >>> ChangeCursor("a1b2", 10).position
        10


    :param log_uuid: Identity of the installed log; a reinstalled log has a new one.
    :param position: Last applied change (SQLite) or transaction horizon (PostgreSQL).
    :param seen: PostgreSQL only: change IDs at or above the horizon already returned.
    :param generation: Trigger installations so far. Triggers dropped and installed
        again may have missed writes in between, so a changed count invalidates the
        cursor.
    """

    log_uuid: str
    position: int
    seen: frozenset[int] = field(default_factory=frozenset)
    generation: int = 0


def quote(name: str) -> str:
    """
    Quote an inspected SQL identifier, rejecting empty and NUL names.

    Example:
        >>> quote('tag"s')
        '"tag""s"'


    :param name: Identifier to quote.
    :return: The double-quoted identifier.
    :raises ValueError: The name is empty, not text, or contains NUL.
    """
    if not isinstance(name, str) or not name or "\x00" in name:
        raise ValueError("A nonempty SQL identifier is required")
    return '"' + name.replace('"', '""') + '"'


def _literal(value: str) -> str:
    """
    Quote trusted text as an SQL string literal.

    Example:
        >>> _literal("it's")
        "'it''s'"


    :param value: Text to embed.
    :return: The single-quoted literal.
    """
    return "'" + value.replace("'", "''") + "'"


def _table_sql(name: str, schema: str | None) -> str:
    """
    Qualify a table for PostgreSQL, or leave it bare for SQLite.

    Example:
        >>> _table_sql("tags", "library")
        '"library"."tags"'


    :param name: Table name.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: The quoted, possibly qualified, name.
    """
    return f"{quote(schema)}.{quote(name)}" if schema else quote(name)


def _token(table: str) -> str:
    """
    Derive the stable per-table part of trigger names.

    Example:
        >>> len(_token("tags"))
        16


    :param table: Physical table name.
    :return: Sixteen hex digits of the name's SHA-256.
    """
    return hashlib.sha256(table.encode()).hexdigest()[:16]


def _sqlite_trigger_names(table: str) -> tuple[str, ...]:
    """
    Name the three SQLite triggers that log a table.

    Example:
        >>> _sqlite_trigger_names("tags")[0].endswith("_insert_v1")
        True


    :param table: Physical table name.
    :return: Insert, update and delete trigger names.
    """
    token = _token(table)
    return tuple(
        f"{_TRIGGER_PREFIX}{token}_{operation}_v1" for operation in _ROW_OPERATIONS
    )


def _postgres_names(table: str) -> tuple[str, str, str]:
    """
    Name the PostgreSQL function and triggers that log a table.

    Example:
        >>> _postgres_names("tags")[1].endswith("_v1")
        True


    :param table: Physical table name.
    :return: Function name, row trigger name and truncate trigger name.
    """
    token = _token(table)
    base = f"{_TRIGGER_PREFIX}{token}"
    return f"{base}_v1", f"{base}_v1", f"{base}_truncate_v1"


def _rows(
    connection: RowSQLConnection, sql: str, parameters: Sequence[Any] = ()
) -> list[Sequence[Any]]:
    """
    Run one query and return its rows, closing the cursor.

    Example:
        >>> import sqlite3
        >>> _rows(sqlite3.connect(":memory:"), "SELECT 1")
        [(1,)]


    :param connection: Borrowed connection.
    :param sql: Query with ``?`` placeholders.
    :param parameters: Bound values.
    :return: All result rows.
    """
    cursor = (
        connection.execute(sql, tuple(parameters))
        if parameters
        else connection.execute(sql)
    )
    try:
        return list(cursor.fetchall())
    finally:
        cursor.close()


def _execute(connection: RowSQLConnection, sql: str) -> None:
    """
    Run one statement and close its cursor.

    Example:
        >>> import sqlite3
        >>> _execute(sqlite3.connect(":memory:"), "CREATE TABLE t (x)")


    :param connection: Borrowed connection.
    :param sql: Statement without placeholders.
    :return: None.
    """
    connection.execute(sql).close()


def _require_schema_name(schema: str | None) -> None:
    """
    Refuse an empty PostgreSQL schema name.

    Example:
        >>> _require_schema_name(None)


    :param schema: PostgreSQL schema, or None for SQLite.
    :return: None.
    :raises ValueError: The schema is given but empty.
    """
    if schema is not None and not schema:
        raise ValueError("A PostgreSQL schema name is required")


def _base_tables(connection: RowSQLConnection, schema: str | None) -> tuple[str, ...]:
    """
    List the catalogue's physical tables.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> _base_tables(c, None)
        ('tags',)


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Sorted table names, views excluded.
    """
    if schema:
        found = _rows(
            connection,
            "SELECT table_name FROM information_schema.tables "
            "WHERE table_schema = ? AND table_type = 'BASE TABLE'",
            (schema,),
        )
    else:
        found = _rows(connection, "SELECT name FROM sqlite_master WHERE type = 'table'")
    return tuple(sorted(str(row[0]) for row in found))


def present(connection: RowSQLConnection, *, schema: str | None = None) -> bool:
    """
    Report whether the log is installed, without writing.

    Example:
        >>> import sqlite3
        >>> present(sqlite3.connect(":memory:"))
        False


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Whether both log tables exist.
    """
    _require_schema_name(schema)
    tables = set(_base_tables(connection, schema))
    return {LOG_TABLE, METADATA_TABLE} <= tables


def _log_state(
    connection: RowSQLConnection, schema: str | None
) -> tuple[str, int]:
    """
    Read the installed log's identity and trigger-installation count.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = install(c, tables=())
        >>> _log_state(c, None)[1]
        1


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: The log's UUID and how many times triggers have been installed.
    :raises ChangeLogUnavailable: The log is absent or its metadata is incomplete.
    """
    if not present(connection, schema=schema):
        raise ChangeLogUnavailable(f"{LOG_TABLE} is not installed")
    rows = _rows(
        connection,
        f"SELECT {METADATA_KEY}, {METADATA_VALUE} FROM {_table_sql(METADATA_TABLE, schema)}",
    )
    values = {str(key): str(value) for key, value in rows}
    if (
        values.get("schema_version") != str(SCHEMA_VERSION)
        or not values.get("log_uuid")
        or not values.get("trigger_generation", "").isdigit()
    ):
        raise ChangeLogUnavailable(
            f"{LOG_TABLE} has unsupported metadata: {sorted(values.items())!r}"
        )
    return values["log_uuid"], int(values["trigger_generation"])


def log_uuid(connection: RowSQLConnection, *, schema: str | None = None) -> str:
    """
    Read the identity of the installed log.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = install(c, tables=())
        >>> len(log_uuid(c))
        36


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: The UUID recorded when the log was installed.
    :raises ChangeLogUnavailable: The log is absent or its metadata is incomplete.
    """
    return _log_state(connection, schema)[0]


def eligible(table: str) -> bool:
    """
    Decide whether a table belongs in the log.

    Every catalogue table is logged except helpers, engine internals and the log.

    Example:
        >>> eligible("tags"), eligible("maintenance_changes"), eligible("catalog_changes")
        (True, False, False)


    :param table: Physical table name.
    :return: Whether triggers should log the table.
    """
    # Deferred: the constants live in the Database facade package, which caches
    # importing this module should not load.
    from LiuXin_alpha.databases.database.constants import HELPER_TABLES

    return not (
        table in HELPER_TABLES
        or table in (LOG_TABLE, METADATA_TABLE)
        or table.startswith(("sqlite_", "pg_", "maintenance_"))
    )


def eligible_tables(
    connection: RowSQLConnection, *, schema: str | None = None
) -> tuple[str, ...]:
    """
    List the catalogue tables the log should cover.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> _ = c.execute("CREATE TABLE preferences (key TEXT)")
        >>> eligible_tables(c)
        ('tags',)


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Sorted names of eligible tables.
    """
    _require_schema_name(schema)
    return tuple(table for table in _base_tables(connection, schema) if eligible(table))


def _shape(
    name: str,
    columns: Sequence[str],
    primary: Sequence[tuple[str, str]],
    foreign: Iterable[str],
) -> TableShape:
    """
    Derive a table's shape from its columns, primary key and foreign-key columns.

    Example:
        >>> _shape("t", ["t_id", "t_name"], [("t_id", "INTEGER")], ())
        TableShape(name='t', id_column='t_id', identity_columns=('t_id',))


    :param name: Physical table name.
    :param columns: Column names in table order.
    :param primary: Primary-key columns with their declared types.
    :param foreign: Columns that reference another table.
    :return: The table's shape.
    """
    foreign = set(foreign)
    id_column = (
        primary[0][0]
        if len(primary) == 1 and primary[0][1].lower() in _INTEGER_TYPES
        else None
    )
    identity = tuple(
        column
        for column in columns
        if column == id_column or column.endswith("_id") or column in foreign
    )
    return TableShape(name, id_column, identity)


def _postgres_shapes(
    connection: RowSQLConnection, schema: str
) -> dict[str, TableShape]:
    """
    Inspect every table in a PostgreSQL schema with three catalogue queries.

    Example:
        >>> _postgres_shapes(postgres_connection, "library")["tags"].id_column  # doctest: +SKIP
        'tag_id'


    :param connection: Borrowed PostgreSQL connection.
    :param schema: Schema to inspect.
    :return: Shapes keyed by table name.
    """
    columns: dict[str, list[str]] = {}
    for table, column in _rows(
        connection,
        "SELECT table_name, column_name FROM information_schema.columns "
        "WHERE table_schema = ? ORDER BY table_name, ordinal_position",
        (schema,),
    ):
        columns.setdefault(str(table), []).append(str(column))
    primary: dict[str, list[tuple[str, str]]] = {}
    for table, column, kind in _rows(
        connection,
        "SELECT c.relname, a.attname, format_type(a.atttypid, a.atttypmod) "
        "FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(i.indkey) "
        "WHERE i.indisprimary AND n.nspname = ?",
        (schema,),
    ):
        primary.setdefault(str(table), []).append((str(column), str(kind)))
    foreign: dict[str, set[str]] = {}
    for table, column in _rows(
        connection,
        "SELECT c.relname, a.attname FROM pg_constraint k "
        "JOIN pg_class c ON c.oid = k.conrelid "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = ANY(k.conkey) "
        "WHERE k.contype = 'f' AND n.nspname = ?",
        (schema,),
    ):
        foreign.setdefault(str(table), set()).add(str(column))
    return {
        table: _shape(table, names, primary.get(table, ()), foreign.get(table, ()))
        for table, names in columns.items()
    }


def _sqlite_shape(connection: RowSQLConnection, table: str) -> TableShape | None:
    """
    Inspect one SQLite table.

    Example:
        >>> import sqlite3
        >>> _sqlite_shape(sqlite3.connect(":memory:"), "missing") is None
        True


    :param connection: Borrowed SQLite connection.
    :param table: Physical table name.
    :return: Its shape, or None when the table does not exist.
    """
    info = _rows(connection, f"PRAGMA table_info({quote(table)})")
    if not info:
        return None
    foreign = (
        str(row[3]) for row in _rows(connection, f"PRAGMA foreign_key_list({quote(table)})")
    )
    return _shape(
        table,
        [str(row[1]) for row in info],
        [(str(row[1]), str(row[2])) for row in info if row[5]],
        foreign,
    )


def _shapes(
    connection: RowSQLConnection, tables: Iterable[str], schema: str | None
) -> list[TableShape]:
    """
    Inspect several tables, in the order given.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> [shape.id_column for shape in _shapes(c, ["tags"], None)]
        ['tag_id']


    :param connection: Borrowed connection.
    :param tables: Physical table names.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: One shape per table.
    :raises ValueError: A table does not exist.
    """
    known = _postgres_shapes(connection, schema) if schema else None
    shapes = []
    for table in tables:
        shape = (
            known.get(table) if known is not None else _sqlite_shape(connection, table)
        )
        if shape is None:
            raise ValueError(f"No such table: {table}")
        shapes.append(shape)
    return shapes


def inspect_table(
    connection: RowSQLConnection, table: str, *, schema: str | None = None
) -> TableShape:
    """
    Find a table's integer ID column and the identity columns its entries keep.

    Identity columns are the ID column, every column named ``*_id``, and every
    foreign-key column (custom-field tables name theirs ``*_book`` and ``*_value``).

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE t (t_id INTEGER PRIMARY KEY, t_owner_id INTEGER, t_name TEXT)")
        >>> inspect_table(c, "t")
        TableShape(name='t', id_column='t_id', identity_columns=('t_id', 't_owner_id'))


    :param connection: Borrowed connection.
    :param table: Physical table name.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: The table's shape.
    :raises ValueError: The table does not exist.
    """
    return _shapes(connection, (table,), schema)[0]


def _sqlite_old_ids(shape: TableShape) -> str:
    """
    Build the SQLite expression for an old row's identity JSON.

    Example:
        >>> _sqlite_old_ids(TableShape("t", "t_id", ("t_id",))).startswith("json_object(")
        True


    :param shape: The table's shape.
    :return: A ``json_object`` call, or ``NULL`` without identity columns.
    """
    if not shape.identity_columns:
        return "NULL"
    arguments = ", ".join(
        f"{_literal(column)}, OLD.{quote(column)}" for column in shape.identity_columns
    )
    return f"json_object({arguments})"


def _postgres_old_ids(shape: TableShape) -> str:
    """
    Build the PostgreSQL expression for an old row's identity JSON.

    Example:
        >>> _postgres_old_ids(TableShape("t", None, ()))
        'NULL'


    :param shape: The table's shape.
    :return: A ``json_build_object`` cast to text, or ``NULL``.
    """
    if not shape.identity_columns:
        return "NULL"
    arguments = ", ".join(
        f"{_literal(column)}, OLD.{quote(column)}" for column in shape.identity_columns
    )
    return f"json_build_object({arguments})::text"


def _sqlite_table_statements(shape: TableShape) -> tuple[str, ...]:
    """
    Render the statements that (re)create a table's SQLite triggers.

    Example:
        >>> statements = _sqlite_table_statements(TableShape("t", "t_id", ("t_id",)))
        >>> len(statements)
        6


    :param shape: The table's shape.
    :return: Drop-and-create statements for the insert, update and delete triggers.
    """
    statements: list[str] = []
    old_ids = _sqlite_old_ids(shape)
    for operation, name in zip(
        _ROW_OPERATIONS, _sqlite_trigger_names(shape.name), strict=True
    ):
        row = "OLD" if operation == "delete" else "NEW"
        row_id = f"{row}.{quote(shape.id_column)}" if shape.id_column else "NULL"
        old = "NULL" if operation == "insert" else old_ids
        statements.append(f"DROP TRIGGER IF EXISTS {quote(name)}")
        statements.append(
            f"CREATE TRIGGER {quote(name)} AFTER {operation.upper()} ON {quote(shape.name)} "
            f"BEGIN INSERT INTO {quote(LOG_TABLE)} {_INSERT_COLUMNS} VALUES "
            f"({_literal(shape.name)}, {row_id}, {_literal(operation)}, {old}, "
            f"{_SQLITE_NOW_MS}); END"
        )
    return tuple(statements)


def _postgres_table_statements(shape: TableShape, schema: str) -> tuple[str, ...]:
    """
    Render the statements that (re)create a table's PostgreSQL function and triggers.

    Example:
        >>> statements = _postgres_table_statements(TableShape("t", "t_id", ("t_id",)), "s")
        >>> statements[0].startswith("CREATE OR REPLACE FUNCTION")
        True


    :param shape: The table's shape.
    :param schema: PostgreSQL schema holding the table and the log.
    :return: Function, row-trigger and truncate-trigger statements.
    """
    function, trigger, truncate = _postgres_names(shape.name)
    log = _table_sql(LOG_TABLE, schema)
    table = _table_sql(shape.name, schema)
    insert = (
        f"INSERT INTO {log} {_INSERT_COLUMNS} VALUES "
        f"({_literal(shape.name)}, "
    )
    new_id = f"NEW.{quote(shape.id_column)}" if shape.id_column else "NULL"
    old_id = f"OLD.{quote(shape.id_column)}" if shape.id_column else "NULL"
    old_ids = _postgres_old_ids(shape)
    body = (
        "BEGIN "
        f"IF TG_OP = 'TRUNCATE' THEN {insert}NULL, 'truncate', NULL, {_POSTGRES_NOW_MS}); "
        f"ELSIF TG_OP = 'INSERT' THEN {insert}{new_id}, 'insert', NULL, {_POSTGRES_NOW_MS}); "
        f"ELSIF TG_OP = 'UPDATE' THEN {insert}{new_id}, 'update', {old_ids}, {_POSTGRES_NOW_MS}); "
        f"ELSE {insert}{old_id}, 'delete', {old_ids}, {_POSTGRES_NOW_MS}); "
        "END IF; RETURN NULL; END"
    )
    qualified_function = _table_sql(function, schema)
    return (
        f"CREATE OR REPLACE FUNCTION {qualified_function}() RETURNS trigger "
        f"LANGUAGE plpgsql AS $body$ {body} $body$",
        f"DROP TRIGGER IF EXISTS {quote(trigger)} ON {table}",
        f"CREATE TRIGGER {quote(trigger)} AFTER INSERT OR UPDATE OR DELETE ON {table} "
        f"FOR EACH ROW EXECUTE FUNCTION {qualified_function}()",
        f"DROP TRIGGER IF EXISTS {quote(truncate)} ON {table}",
        f"CREATE TRIGGER {quote(truncate)} AFTER TRUNCATE ON {table} "
        f"FOR EACH STATEMENT EXECUTE FUNCTION {qualified_function}()",
    )


def _log_statements(schema: str | None) -> tuple[str, ...]:
    """
    Render the statements that create the log and its metadata tables.

    Example:
        >>> _log_statements(None)[0].startswith('CREATE TABLE "catalog_changes"')
        True


    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Table and index statements.
    """
    operations = ", ".join(_literal(operation) for operation in OPERATIONS)
    log = _table_sql(LOG_TABLE, schema)
    metadata = (
        f"CREATE TABLE {_table_sql(METADATA_TABLE, schema)} "
        f"({METADATA_KEY} TEXT PRIMARY KEY, {METADATA_VALUE} TEXT NOT NULL)"
    )
    integer, identity = (
        ("BIGINT", "BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY")
        if schema
        else ("INTEGER", "INTEGER PRIMARY KEY AUTOINCREMENT")
    )
    txid = (
        f"{CHANGE_TXID} xid8 NOT NULL DEFAULT pg_current_xact_id(), " if schema else ""
    )
    table = (
        f"CREATE TABLE {log} ({CHANGE_ID} {identity}, "
        f"{CHANGE_TABLE} TEXT NOT NULL, {CHANGE_ROW_ID} {integer}, "
        f"{CHANGE_OPERATION} TEXT NOT NULL CHECK ({CHANGE_OPERATION} IN ({operations})), "
        f"{CHANGE_OLD_IDS} TEXT, {txid}{CHANGE_CREATED_MS} {integer} NOT NULL)"
    )
    if schema:
        index = f"CREATE INDEX {quote(LOG_TABLE + '_txid_idx')} ON {log} ({CHANGE_TXID})"
        return table, index, metadata
    return table, metadata


def _log_columns(schema: str | None) -> dict[str, tuple[tuple[str, str, bool], ...]]:
    """
    Declare the log tables' columns, as their DDL declares them.

    Example:
        >>> _log_columns(None)["catalog_changes"][0]
        ('catalog_change_id', 'INTEGER', True)


    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Per table, each column's name, declared type and whether it is the key.
    """
    integer = "BIGINT" if schema else "INTEGER"
    changes = (
        (CHANGE_ID, integer, True),
        (CHANGE_TABLE, "TEXT", False),
        (CHANGE_ROW_ID, integer, False),
        (CHANGE_OPERATION, "TEXT", False),
        (CHANGE_OLD_IDS, "TEXT", False),
        *(((CHANGE_TXID, "xid8", False),) if schema else ()),
        (CHANGE_CREATED_MS, integer, False),
    )
    metadata = ((METADATA_KEY, "TEXT", True), (METADATA_VALUE, "TEXT", False))
    return {LOG_TABLE: changes, METADATA_TABLE: metadata}


def _seed_column_metadata(connection: RowSQLConnection, schema: str | None) -> None:
    """
    Record column policies for the log's own columns, as for every catalogue column.

    A catalogue keeps a ``column_metadata`` row per physical column. The log's
    tables are created after the generator seeds that table, and on existing
    catalogues long after, so the install records them itself. Existing rows are
    kept; a catalogue without ``column_metadata`` is left alone.

    Example:
        >>> import sqlite3
        >>> _seed_column_metadata(sqlite3.connect(":memory:"), None)


    :param connection: Borrowed connection inside the install.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: None.
    """
    from LiuXin_alpha.databases.column_metadata import (
        COLUMN_METADATA_TABLE,
        column_options_to_json,
        infer_column_metadata,
    )

    if COLUMN_METADATA_TABLE not in _base_tables(connection, schema):
        return
    target = _table_sql(COLUMN_METADATA_TABLE, schema)
    for table, columns in _log_columns(schema).items():
        for column, declared, primary in columns:
            policy = infer_column_metadata(
                table, column, declared, is_primary_key=primary, is_foreign_key=False
            )
            connection.execute(
                f"INSERT INTO {target} (column_metadata_table_name, "
                "column_metadata_column_name, column_metadata_case_sensitive, "
                "column_metadata_semantic_role, column_metadata_normalization_profile, "
                "column_metadata_comparison_column, column_metadata_empty_value_policy, "
                "column_metadata_merge_policy, column_metadata_validation_profile, "
                "column_metadata_formatting_options_json, "
                "column_metadata_display_options_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING",
                (
                    policy.table,
                    policy.column,
                    int(policy.case_sensitive),
                    policy.semantic_role.value,
                    policy.normalization_profile.value,
                    policy.comparison_column,
                    policy.empty_value_policy.value,
                    policy.merge_policy.value,
                    policy.validation_profile.value,
                    column_options_to_json(policy.formatting_options),
                    column_options_to_json(policy.display_options),
                ),
            ).close()


def plan_install(
    connection: RowSQLConnection,
    *,
    schema: str | None = None,
    tables: Iterable[str] | None = None,
) -> tuple[str, ...]:
    """
    Render, without running, the statements :func:`install` would run.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> len(plan_install(c))
        8


    :param connection: Borrowed connection, used only to inspect tables.
    :param schema: PostgreSQL schema, or None for SQLite.
    :param tables: Tables to cover; None covers every eligible table.
    :return: Statements in execution order. Metadata rows are written by install.
    :raises ValueError: A named table is not eligible or does not exist.
    """
    _require_schema_name(schema)
    selected = (
        eligible_tables(connection, schema=schema)
        if tables is None
        else tuple(dict.fromkeys(tables))
    )
    for table in selected:
        if not eligible(table):
            raise ValueError(f"{table} is not a catalogue table the log can cover")
    statements = [] if present(connection, schema=schema) else list(_log_statements(schema))
    for shape in _shapes(connection, selected, schema):
        statements.extend(
            _postgres_table_statements(shape, schema)
            if schema
            else _sqlite_table_statements(shape)
        )
    return tuple(statements)


def _record_install(
    connection: RowSQLConnection, schema: str | None, *, created: bool, triggers: bool
) -> str | None:
    """
    Write the log's metadata for a new install, or count a trigger reinstall.

    Example:
        >>> _record_install(connection, None, created=True, triggers=True)  # doctest: +SKIP
        '6f1c...'


    :param connection: Borrowed connection inside the install.
    :param schema: PostgreSQL schema, or None for SQLite.
    :param created: Whether this install created the log tables.
    :param triggers: Whether this install (re)created any triggers.
    :return: The new log's UUID, or None when the log already existed.
    """
    metadata = _table_sql(METADATA_TABLE, schema)
    if not created:
        if triggers:
            generation = _log_state(connection, schema)[1] + 1
            connection.execute(
                f"UPDATE {metadata} SET {METADATA_VALUE} = ? "
                f"WHERE {METADATA_KEY} = 'trigger_generation'",
                (str(generation),),
            ).close()
        return None
    identity = str(uuid.uuid4())
    for key, value in (
        ("schema_version", str(SCHEMA_VERSION)),
        ("log_uuid", identity),
        ("installed_ms", str(int(time.time() * 1000))),
        ("trigger_generation", "1"),
    ):
        connection.execute(
            f"INSERT INTO {metadata} ({METADATA_KEY}, {METADATA_VALUE}) VALUES (?, ?)",
            (key, value),
        ).close()
    _seed_column_metadata(connection, schema)
    return identity


def install(
    connection: RowSQLConnection,
    *,
    schema: str | None = None,
    tables: Iterable[str] | None = None,
) -> dict[str, Any]:
    """
    Create the log if absent and (re)install triggers, in the caller's transaction.

    Existing entries are kept, so reinstalling triggers never loses history. Each
    call that installs triggers counts one more trigger generation, which makes
    readers' earlier cursors refuse to continue: writes made while a trigger was
    missing would not be in the log. The caller owns the transaction and
    serializes concurrent installs. On SQLite the
    statements run under a savepoint, so outside a transaction the install
    commits as one unit and a failure leaves nothing behind.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> install(c)["tables"]
        ('tags',)


    :param connection: Borrowed connection inside a write transaction.
    :param schema: PostgreSQL schema, or None for SQLite.
    :param tables: Tables to cover; None covers every eligible table.
    :return: Mapping with the log's ``log_uuid`` and the ``tables`` covered by this call.
    """
    selected = (
        eligible_tables(connection, schema=schema)
        if tables is None
        else tuple(dict.fromkeys(tables))
    )
    created = not present(connection, schema=schema)
    plan = plan_install(connection, schema=schema, tables=selected)
    # A SQLite savepoint keeps the install atomic and stops a connection that
    # autocommits DDL from syncing once per trigger (seconds for a catalogue).
    savepoint = None if schema else quote("liuxin_change_log_install")
    if savepoint:
        _execute(connection, f"SAVEPOINT {savepoint}")
    try:
        for statement in plan:
            _execute(connection, statement)
        identity = _record_install(
            connection, schema, created=created, triggers=bool(selected)
        )
    except BaseException:
        if savepoint:
            _execute(connection, f"ROLLBACK TO {savepoint}")
            _execute(connection, f"RELEASE {savepoint}")
        raise
    if savepoint:
        _execute(connection, f"RELEASE {savepoint}")
    if identity is None:
        identity = log_uuid(connection, schema=schema)
    return {"log_uuid": identity, "tables": selected}


def install_table(
    connection: RowSQLConnection, table: str, *, schema: str | None = None
) -> bool:
    """
    Cover a newly created table, when the catalogue has the log.

    Call it in the transaction that creates the table, such as a custom field's.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> install_table(c, "tags")
        False


    :param connection: Borrowed connection inside the creating transaction.
    :param table: Newly created table.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Whether triggers were installed; False when the log is absent.
    """
    if not present(connection, schema=schema):
        return False
    install(connection, schema=schema, tables=(table,))
    return True


def covered_tables(
    connection: RowSQLConnection, *, schema: str | None = None
) -> frozenset[str]:
    """
    List the tables whose current triggers write to the log.

    A table renamed or rebuilt after its triggers were installed is not covered,
    because trigger names derive from the table name.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> _ = install(c)
        >>> sorted(covered_tables(c))
        ['tags']


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Covered table names; empty when the log is absent.
    """
    if not present(connection, schema=schema):
        return frozenset()
    if schema:
        found = _rows(
            connection,
            "SELECT c.relname, t.tgname FROM pg_trigger t "
            "JOIN pg_class c ON c.oid = t.tgrelid "
            "JOIN pg_namespace n ON n.oid = c.relnamespace "
            "WHERE n.nspname = ? AND NOT t.tgisinternal "
            "AND left(t.tgname, ?) = ?",
            (schema, len(_TRIGGER_PREFIX), _TRIGGER_PREFIX),
        )
    else:
        found = _rows(
            connection,
            "SELECT tbl_name, name FROM sqlite_master WHERE type = 'trigger' "
            "AND substr(name, 1, ?) = ?",
            (len(_TRIGGER_PREFIX), _TRIGGER_PREFIX),
        )
    by_table: dict[str, set[str]] = {}
    for table, name in found:
        by_table.setdefault(str(table), set()).add(str(name))
    covered = set()
    for table, names in by_table.items():
        expected = (
            set(_postgres_names(table)[1:]) if schema else set(_sqlite_trigger_names(table))
        )
        if expected <= names:
            covered.add(table)
    return frozenset(covered)


def _horizon(connection: RowSQLConnection) -> int:
    """
    Read PostgreSQL's oldest still-running transaction ID.

    Example:
        >>> _horizon(postgres_connection)  # doctest: +SKIP
        7412


    :param connection: Borrowed PostgreSQL connection.
    :return: ``pg_snapshot_xmin`` of the current snapshot.
    """
    rows = _rows(connection, "SELECT pg_snapshot_xmin(pg_current_snapshot())::text")
    return int(rows[0][0])


def current_cursor(
    connection: RowSQLConnection, *, schema: str | None = None
) -> ChangeCursor:
    """
    Mark the log's current end, for a reader about to load current data.

    Take the cursor before reading the data it accompanies. A change committed
    in between is then both in the data and after the cursor, and applying it
    again is harmless; taking the cursor afterwards could skip it.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = install(c, tables=())
        >>> current_cursor(c).position
        0


    :param connection: Borrowed connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Cursor positioned after every entry committed so far.
    :raises ChangeLogUnavailable: The log is absent.
    """
    identity, generation = _log_state(connection, schema)
    if schema:
        return ChangeCursor(identity, _horizon(connection), generation=generation)
    rows = _rows(
        connection, f"SELECT COALESCE(MAX({CHANGE_ID}), 0) FROM {quote(LOG_TABLE)}"
    )
    return ChangeCursor(identity, int(rows[0][0]), generation=generation)


def _entry(row: Sequence[Any]) -> ChangeEntry:
    """
    Decode one log row.

    Example:
        >>> _entry((1, "tags", 5, "insert", None)).table
        'tags'


    :param row: Change ID, table, row ID, operation and old-identity values.
    :return: The decoded entry.
    """
    change_id, table, row_id, operation, old_ids = row[:5]
    return ChangeEntry(
        int(change_id),
        str(table),
        None if row_id is None else int(row_id),
        str(operation),
        None if old_ids is None else json.loads(old_ids),
    )


def read_changes(
    connection: RowSQLConnection,
    cursor: ChangeCursor,
    *,
    schema: str | None = None,
    limit: int | None = None,
) -> tuple[tuple[ChangeEntry, ...], ChangeCursor]:
    """
    Return the entries committed since a cursor, and the cursor after them.

    On SQLite, which has one writer at a time, entries become visible in
    ``change_id`` order and the cursor is the last one returned. On PostgreSQL a
    later ``change_id`` can commit first, so the cursor is a transaction-ID
    horizon read before the entries: every transaction older than it has
    finished. Entries at or above the horizon are returned once and remembered
    in ``seen`` until the horizon passes them; a long-running writer elsewhere
    therefore delays nothing.

    Example:
        >>> import sqlite3
        >>> c = sqlite3.connect(":memory:")
        >>> _ = c.execute("CREATE TABLE tags (tag_id INTEGER PRIMARY KEY)")
        >>> _ = install(c)
        >>> start = current_cursor(c)
        >>> _ = c.execute("INSERT INTO tags VALUES (5)")
        >>> entries, after = read_changes(c, start)
        >>> [(e.table, e.row_id, e.operation) for e in entries], after.position
        ([('tags', 5, 'insert')], 1)


    :param connection: Borrowed connection.
    :param cursor: Cursor from :func:`current_cursor` or a previous call.
    :param schema: PostgreSQL schema, or None for SQLite.
    :param limit: Most entries the caller will apply; more pending raises.
    :return: New entries in ``change_id`` order, and the advanced cursor.
    :raises ChangeLogUnavailable: The log is absent, it or its triggers were
        reinstalled, its entries end before the cursor, or more than ``limit``
        entries are pending.
    """
    identity, generation = _log_state(connection, schema)
    if identity != cursor.log_uuid:
        raise ChangeLogUnavailable(f"{LOG_TABLE} was reinstalled since the cursor")
    if generation != cursor.generation:
        raise ChangeLogUnavailable(
            f"{LOG_TABLE} triggers were reinstalled since the cursor"
        )
    log = _table_sql(LOG_TABLE, schema)
    fetch = None if limit is None else limit + 1 + len(cursor.seen)
    bound = "" if fetch is None else f" LIMIT {int(fetch)}"
    if schema:
        horizon = _horizon(connection)
        rows = _rows(
            connection,
            f"SELECT {_READ_COLUMNS}, {CHANGE_TXID}::text FROM {log} "
            f"WHERE {CHANGE_TXID} >= CAST(? AS xid8) ORDER BY {CHANGE_ID}{bound}",
            (str(cursor.position),),
        )
        if fetch is not None and len(rows) >= fetch:
            raise ChangeLogUnavailable(f"More than {limit} pending {LOG_TABLE} entries")
        entries = tuple(
            _entry(row) for row in rows if int(row[0]) not in cursor.seen
        )
        seen = frozenset(int(row[0]) for row in rows if int(row[5]) >= horizon)
        if limit is not None and len(entries) > limit:
            raise ChangeLogUnavailable(f"More than {limit} pending {LOG_TABLE} entries")
        return entries, ChangeCursor(cursor.log_uuid, horizon, seen, generation)
    last = _rows(connection, f"SELECT COALESCE(MAX({CHANGE_ID}), 0) FROM {log}")
    if int(last[0][0]) < cursor.position:
        raise ChangeLogUnavailable(f"{LOG_TABLE} ends before the cursor")
    rows = _rows(
        connection,
        f"SELECT {_READ_COLUMNS} FROM {log} WHERE {CHANGE_ID} > ? "
        f"ORDER BY {CHANGE_ID}{bound}",
        (cursor.position,),
    )
    if limit is not None and len(rows) > limit:
        raise ChangeLogUnavailable(f"More than {limit} pending {LOG_TABLE} entries")
    entries = tuple(_entry(row) for row in rows)
    position = entries[-1].change_id if entries else cursor.position
    return entries, ChangeCursor(cursor.log_uuid, position, generation=generation)


__all__ = [
    "LOG_TABLE",
    "METADATA_TABLE",
    "OPERATIONS",
    "SCHEMA_VERSION",
    "ChangeCursor",
    "ChangeEntry",
    "ChangeLogUnavailable",
    "TableShape",
    "covered_tables",
    "current_cursor",
    "eligible",
    "eligible_tables",
    "inspect_table",
    "install",
    "install_table",
    "log_uuid",
    "plan_install",
    "present",
    "read_changes",
]
