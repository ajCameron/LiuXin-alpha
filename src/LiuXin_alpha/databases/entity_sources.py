"""
Remember which Provider record each catalogue entity was made from.

A row says that one entity (a Work, an Expression, ...) came from one source
record, at the revision the source reported, and what wrote it. Promoting the
same record again looks here first and finds the entity it already made.

This module owns SQL only, in the caller's transaction, as the command journal
does: nothing is opened or committed here. The table is a helper installed on
first use inside a serialized write, so catalogues made before it need no
schema revision.

Rows are not foreign keys, so readers check that an entity still exists before
trusting a row. SQLite used to reuse the highest deleted row id, so on SQLite a
delete trigger on each entity table removes the entity's rows; without it a
new, unrelated Work could inherit an old link. PostgreSQL identity columns
never reuse ids, so a stale row there only names a missing entity. Install
repairs missing SQLite triggers, for instance after a rebuild dropped them.
Entity types are checked here rather than by the table, so a new type needs no
table rebuild.
"""

from __future__ import annotations

import time
from dataclasses import dataclass

from LiuXin_alpha.databases.command_journal import (
    JournalConnection,
    fetchone,
    positional,
)
from LiuXin_alpha.databases.maintenance.schema import table_sql

TABLE = "entity_sources"
# Each entity type's table and id column.
OWNERS = {
    "work": ("works", "work_id"),
    "expression": ("expressions", "expression_id"),
    "manifestation": ("manifestations", "manifestation_id"),
    "item": ("items", "item_id"),
    "agent": ("agents", "agent_id"),
}
ENTITY_TYPES = frozenset(OWNERS)
_COLUMNS = (
    "entity_type, entity_id, provider_id, record_kind, external_id, "
    "revision, origin, created_ms"
)


@dataclass(frozen=True, slots=True)
class EntitySource:
    """
    Link one catalogue entity to the source record it was made from.

    Example:
        >>> EntitySource("work", 7, "gutenberg", "ebook", "84", "r1", "providers.promote").entity_type
        'work'


    :ivar entity_type: ``work``, ``expression``, ``manifestation``, ``item`` or ``agent``.
    :ivar entity_id: The entity's row id.
    :ivar provider_id: The configured source instance.
    :ivar record_kind: The record's kind, as the source names it.
    :ivar external_id: The record's exact identity within the source.
    :ivar revision: The revision the source reported when the entity was made, if any.
    :ivar origin: What wrote the link, such as ``providers.promote``.
    :ivar created_ms: When the link was written, in Unix milliseconds; 0 means now.
    """

    entity_type: str
    entity_id: int
    provider_id: str
    record_kind: str
    external_id: str
    revision: str | None
    origin: str
    created_ms: int = 0

    def __post_init__(self) -> None:
        """
        Reject an unknown entity type, a non-integer id or blank identity text.

        Example:
            >>> EntitySource("shelf", 1, "p", "k", "x", None, "o")
            Traceback (most recent call last):
            ValueError: Unknown entity type: 'shelf'


        :return: None.
        :raises ValueError: If a field is malformed.
        """
        if self.entity_type not in ENTITY_TYPES:
            raise ValueError(f"Unknown entity type: {self.entity_type!r}")
        if type(self.entity_id) is not int or self.entity_id < 1:
            raise ValueError("entity_id must be a positive integer.")
        for name in ("provider_id", "record_kind", "external_id", "origin"):
            value = getattr(self, name)
            if not isinstance(value, str) or not value:
                raise ValueError(f"{name} must be non-empty text.")

    def to_dict(self) -> dict[str, object]:
        """
        Project the link for a JSON result.

        Example:
            >>> EntitySource("work", 7, "p", "k", "x", None, "o", 5).to_dict()["external_id"]
            'x'


        :return: Every field by name.
        """
        return {
            "entity_type": self.entity_type,
            "entity_id": self.entity_id,
            "provider_id": self.provider_id,
            "record_kind": self.record_kind,
            "external_id": self.external_id,
            "revision": self.revision,
            "origin": self.origin,
            "created_ms": self.created_ms,
        }


def present(connection: JournalConnection, schema: str | None = None) -> bool:
    """
    Report whether the selected catalogue has the table, without creating it.

    Example:
        >>> present(connection)  # doctest: +SKIP
        False


    :param connection: A catalogue connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: True when the table exists.
    """
    if schema:
        row = fetchone(
            connection,
            "SELECT 1 FROM information_schema.tables WHERE table_schema=? AND table_name=?",
            (schema, TABLE),
        )
    else:
        row = fetchone(
            connection,
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (TABLE,),
        )
    return row is not None


def install(connection: JournalConnection, schema: str | None = None) -> None:
    """
    Create the table and its indexes inside a serialized write, on first use.

    A PostgreSQL advisory lock serializes the first DDL across processes;
    SQLite's write transaction already excludes other writers. Rolling back the
    enclosing write also rolls back a first installation.

    Example:
        >>> install(connection)  # doctest: +SKIP


    :param connection: The write transaction's connection.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: None.
    """
    if present(connection, schema):
        if not schema:
            _sqlite_delete_triggers(connection)
        return
    if schema:
        fetchone(
            connection,
            "SELECT pg_advisory_xact_lock(hashtext(?))",
            (schema + ":" + TABLE,),
        )
    identity = (
        "BIGSERIAL PRIMARY KEY" if schema else "INTEGER PRIMARY KEY AUTOINCREMENT"
    )
    table = table_sql(TABLE, schema)
    connection.execute(
        f"CREATE TABLE IF NOT EXISTS {table} ("
        f"entity_source_id {identity}, entity_type TEXT NOT NULL, "
        "entity_id BIGINT NOT NULL, provider_id TEXT NOT NULL, "
        "record_kind TEXT NOT NULL, external_id TEXT NOT NULL, revision TEXT, "
        "origin TEXT NOT NULL, created_ms BIGINT NOT NULL, "
        "UNIQUE (provider_id, record_kind, external_id, entity_type, entity_id))"
    ).close()
    connection.execute(
        f"CREATE INDEX IF NOT EXISTS entity_sources_entity_idx ON {table} "
        "(entity_type, entity_id)"
    ).close()
    if not schema:
        _sqlite_delete_triggers(connection)


def _sqlite_delete_triggers(connection: JournalConnection) -> None:
    """
    Remove an entity's links when SQLite deletes it, for each entity table present.

    Example:
        >>> _sqlite_delete_triggers(connection)  # doctest: +SKIP


    :param connection: The write transaction's SQLite connection.
    :return: None.
    """
    for entity_type, (owner, id_column) in OWNERS.items():
        exists = fetchone(
            connection,
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (owner,),
        )
        if exists is None:
            continue
        connection.execute(
            f'CREATE TRIGGER IF NOT EXISTS "liuxin_entity_sources_{owner}_delete" '
            f'AFTER DELETE ON "{owner}" BEGIN DELETE FROM "{TABLE}" '
            f"WHERE entity_type = '{entity_type}' "
            f'AND entity_id = OLD."{id_column}"; END'
        ).close()


def reserve(
    connection: JournalConnection,
    provider_id: str,
    record_kind: str,
    external_id: str,
    schema: str | None = None,
) -> None:
    """
    Serialize PostgreSQL writers promoting one record until the transaction ends.

    A hash collision only serializes two unrelated records. SQLite callers
    already hold the serialized write.

    Example:
        >>> reserve(connection, "gutenberg", "ebook", "84", "public")  # doctest: +SKIP


    :param connection: The write transaction's connection.
    :param provider_id: The source instance.
    :param record_kind: The record's kind.
    :param external_id: The record's identity.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: None.
    """
    if schema:
        key = "\x1f".join((schema, TABLE, provider_id, record_kind, external_id))
        fetchone(connection, "SELECT pg_advisory_xact_lock(hashtext(?))", (key,))


def add(
    connection: JournalConnection, link: EntitySource, schema: str | None = None
) -> EntitySource:
    """
    Store one link; the caller installs the table and owns the transaction.

    Example:
        >>> add(connection, EntitySource("work", 7, "p", "k", "x", None, "o"))  # doctest: +SKIP


    :param connection: The write transaction's connection.
    :param link: The link to store; a zero ``created_ms`` is replaced by now.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: The link as stored.
    :raises Exception: The driver's integrity error if the same link exists.
    """
    stored = link
    if not link.created_ms:
        stored = EntitySource(
            link.entity_type,
            link.entity_id,
            link.provider_id,
            link.record_kind,
            link.external_id,
            link.revision,
            link.origin,
            time.time_ns() // 1_000_000,
        )
    connection.execute(
        f"INSERT INTO {table_sql(TABLE, schema)} ({_COLUMNS}) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            stored.entity_type,
            stored.entity_id,
            stored.provider_id,
            stored.record_kind,
            stored.external_id,
            stored.revision,
            stored.origin,
            stored.created_ms,
        ),
    ).close()
    return stored


def for_record(
    connection: JournalConnection,
    provider_id: str,
    record_kind: str,
    external_id: str,
    schema: str | None = None,
) -> list[EntitySource]:
    """
    List the entities made from one record, oldest first, without installing.

    Example:
        >>> for_record(connection, "gutenberg", "ebook", "84")  # doctest: +SKIP
        []


    :param connection: A catalogue connection.
    :param provider_id: The source instance.
    :param record_kind: The record's kind.
    :param external_id: The record's exact identity.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Links in the order they were written; some may name deleted entities.
    """
    return _select(
        connection,
        "provider_id=? AND record_kind=? AND external_id=?",
        (provider_id, record_kind, external_id),
        schema,
    )


def for_entity(
    connection: JournalConnection,
    entity_type: str,
    entity_id: int,
    schema: str | None = None,
) -> list[EntitySource]:
    """
    List the records one entity was made from, oldest first, without installing.

    Example:
        >>> for_entity(connection, "work", 7)  # doctest: +SKIP
        []


    :param connection: A catalogue connection.
    :param entity_type: The entity's type.
    :param entity_id: The entity's row id.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Links in the order they were written.
    """
    return _select(
        connection, "entity_type=? AND entity_id=?", (entity_type, entity_id), schema
    )


def _select(
    connection: JournalConnection,
    where: str,
    parameters: tuple[object, ...],
    schema: str | None,
) -> list[EntitySource]:
    """
    Read links matching a fixed condition, or none when the table is absent.

    Example:
        >>> _select(connection, "entity_type=? AND entity_id=?", ("work", 7), None)  # doctest: +SKIP
        []


    :param connection: A catalogue connection.
    :param where: A fixed SQL condition with ``?`` placeholders.
    :param parameters: Values for the placeholders.
    :param schema: PostgreSQL schema, or None for SQLite.
    :return: Links in write order.
    """
    if not present(connection, schema):
        return []
    cursor = connection.execute(
        f"SELECT {_COLUMNS} FROM {table_sql(TABLE, schema)} "
        f"WHERE {where} ORDER BY entity_source_id",
        parameters,
    )
    try:
        rows = [positional(row) for row in cursor.fetchall()]
    finally:
        cursor.close()
    return [
        EntitySource(
            str(row[0]),
            int(row[1]),
            str(row[2]),
            str(row[3]),
            str(row[4]),
            None if row[5] is None else str(row[5]),
            str(row[6]),
            int(row[7]),
        )
        for row in rows
    ]
