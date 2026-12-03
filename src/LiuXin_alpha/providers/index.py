"""
Indexed immutable foreign records with atomic, streaming snapshot builds.
"""

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from collections.abc import Iterable
from contextlib import closing
from dataclasses import asdict
from pathlib import Path
from typing import Any, cast

# Todo: No relative imports
from .api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    ProviderAssetNotFound,
    ProviderAssetRef,
    ProviderCapabilities,
    ProviderCursor,
    ProviderCursorError,
    ProviderDescription,
    ProviderPage,
    ProviderRecordNotFound,
    ProviderRecordRef,
    SourceRecord,
)
from .api.models import Operation, page_size
from .paging import check_cursor, request_scope
from .serialization import read_asset, read_record, record_data

FORMAT = "liuxin-provider-index-1"


def build_index(
    destination: Path,
    records: Iterable[tuple[SourceRecord, Iterable[ExternalAssetDescriptor]]],
    *,
    kind: str,
    metadata: dict[str, str] | None = None,
) -> str:
    """
    Build beside the destination and replace only a recognized source index.

    :param destination:
    :param records:
    :param kind:
    :param metadata:
    :return:
    """
    destination = Path(destination)
    if destination.is_symlink():
        raise ValueError("Index destination cannot be a symlink.")
    if destination.exists():
        with closing(
            sqlite3.connect(destination.resolve().as_uri() + "?mode=ro", uri=True)
        ) as old:
            if old.execute(
                "SELECT value FROM metadata WHERE key='format'"
            ).fetchone() != (FORMAT,):
                raise ValueError("Refusing to replace an unrelated file.")
    destination.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=".provider-", dir=destination.parent)
    os.close(fd)
    digest = hashlib.sha256()
    try:
        conn = sqlite3.connect(name)
        try:
            conn.executescript("""
                CREATE TABLE metadata(key TEXT PRIMARY KEY, value TEXT NOT NULL);
                CREATE TABLE records(kind TEXT, id TEXT, payload TEXT NOT NULL, search TEXT NOT NULL, PRIMARY KEY(kind,id));
                CREATE TABLE identifiers(namespace TEXT, value TEXT, kind TEXT, id TEXT);
                CREATE INDEX identifiers_lookup ON identifiers(namespace,value,kind,id);
                CREATE TABLE assets(id TEXT PRIMARY KEY, kind TEXT, record_id TEXT, payload TEXT NOT NULL);
                CREATE INDEX assets_record ON assets(kind,record_id,id);
            """)
            for record, assets in records:
                payload = json.dumps(
                    record_data(record), sort_keys=True, ensure_ascii=False
                )
                digest.update(payload.encode() + b"\n")
                conn.execute(
                    "INSERT INTO records VALUES(?,?,?,?)",
                    (
                        record.ref.kind,
                        record.ref.external_id,
                        payload,
                        "\n".join(str(c.value) for c in record.claims).casefold(),
                    ),
                )
                conn.executemany(
                    "INSERT INTO identifiers VALUES(?,?,?,?)",
                    (
                        (i.namespace, i.value, record.ref.kind, record.ref.external_id)
                        for i in record.identifiers
                    ),
                )
                for asset in assets:
                    if asset.record_ref != record.ref:
                        raise ValueError("Indexed asset belongs to a different record.")
                    data = json.dumps(asdict(asset), sort_keys=True, ensure_ascii=False)
                    digest.update(data.encode() + b"\n")
                    conn.execute(
                        "INSERT INTO assets VALUES(?,?,?,?)",
                        (
                            asset.ref.external_id,
                            record.ref.kind,
                            record.ref.external_id,
                            data,
                        ),
                    )
            extra = dict(metadata or {})
            extra.update(format=FORMAT, kind=kind, snapshot=digest.hexdigest())
            conn.executemany("INSERT INTO metadata VALUES(?,?)", sorted(extra.items()))
            conn.commit()
        finally:
            conn.close()
        with open(name, "rb") as completed:
            os.fsync(completed.fileno())
        os.replace(name, destination)
        return digest.hexdigest()
    finally:
        Path(name).unlink(missing_ok=True)


class IndexedProvider(BaseProvider):
    """
    Read a pinned SQLite snapshot with indexed identity and identifier access.
    """

    def __init__(
        self,
        provider_id: str,
        catalogue: Path,
        *,
        label: str | None = None,
        open_asset: bool = False,
    ) -> None:
        self._lock = threading.RLock()
        self._db = sqlite3.connect(
            Path(catalogue).resolve().as_uri() + "?mode=ro",
            uri=True,
            check_same_thread=False,
        )
        try:
            self._db.execute("PRAGMA query_only=ON")
            self.metadata = dict(self._db.execute("SELECT key,value FROM metadata"))
            if self.metadata.get("format") != FORMAT:
                raise ValueError("Not a supported Provider index.")
            self._description = ProviderDescription(
                provider_id,
                self.metadata["kind"],
                label or self.metadata["kind"],
                ProviderCapabilities(
                    lookup=True,
                    search=True,
                    enumerate_records=True,
                    assets=True,
                    open_asset=open_asset,
                ),
                self.metadata["snapshot"],
            )
        except BaseException:
            self._db.close()
            raise

    @property
    def description(self) -> ProviderDescription:
        return self._description

    def close(self) -> None:
        with self._lock:
            self._db.close()

    def _rows(self, sql: str, args: tuple[Any, ...]) -> list[Any]:
        with self._lock:
            return self._db.execute(sql, args).fetchall()

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        rows = self._rows(
            "SELECT payload FROM records WHERE kind=? AND id=?",
            (ref.kind, ref.external_id),
        )
        if ref.provider_id != self.description.provider_id or not rows:
            raise ProviderRecordNotFound("Record is absent from this snapshot.")
        return read_record(json.loads(rows[0][0]), ref.provider_id)

    def get_asset(self, ref: ProviderAssetRef) -> ExternalAssetDescriptor:
        rows = self._rows("SELECT payload FROM assets WHERE id=?", (ref.external_id,))
        if ref.provider_id != self.description.provider_id or not rows:
            raise ProviderAssetNotFound("Asset is absent from this snapshot.")
        return read_asset(json.loads(rows[0][0]), ref.provider_id)

    def _page(
        self,
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
        condition: str = "1",
        args: tuple[Any, ...] = (),
        *,
        assets: bool = False,
    ) -> ProviderPage[Any]:
        page_size(limit)
        description = self.description
        check_cursor(
            cursor,
            provider_id=description.provider_id,
            snapshot_id=description.snapshot_id,
            operation=operation,
            scope=scope,
        )
        after = ("", "")
        if cursor is not None:
            try:
                value = json.loads(cursor.token)
                if (
                    not isinstance(value, list)
                    or len(cast(list[Any], value)) != 2  # type: ignore[redundant-cast]
                    or any(not isinstance(v, str) for v in cast(list[Any], value))  # type: ignore[redundant-cast]
                ):
                    raise ValueError
                after = cast(tuple[str, str], tuple(cast(list[str], value)))
            except ValueError, TypeError:
                raise ProviderCursorError("Invalid index continuation.") from None
        table, first = ("assets", "''") if assets else ("records", "kind")
        where = f"({condition}) AND ({first},id)>(?,?)"
        if cursor is not None and not self._rows(
            f"SELECT 1 FROM {table} WHERE ({condition}) AND ({first},id)=(?,?)",
            (*args, *after),
        ):
            raise ProviderCursorError("Continuation is absent from this query.")
        rows = self._rows(
            f"SELECT {first},id,payload FROM {table} WHERE {where} ORDER BY {first},id LIMIT ?",
            (*args, *after, limit + 1),
        )
        more = len(rows) > limit
        rows = rows[:limit]
        decode = read_asset if assets else read_record
        return ProviderPage(
            description.provider_id,
            tuple(decode(json.loads(row[2]), description.provider_id) for row in rows),
            "more" if more else "complete",
            description.snapshot_id,
            ProviderCursor(
                description.provider_id,
                description.snapshot_id,
                operation,
                scope,
                json.dumps(list(rows[-1][:2])),
            )
            if more
            else None,
        )

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        return self._page(
            "search",
            request_scope(query),
            cursor,
            limit,
            "instr(search,?)>0",
            (query.casefold(),),
        )

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        return self._page(
            "lookup",
            request_scope(identifier.namespace, identifier.value),
            cursor,
            limit,
            "(kind,id) IN (SELECT kind,id FROM identifiers WHERE namespace=? AND value=?)",
            (identifier.namespace, identifier.value),
        )

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        return self._page("enumerate_records", request_scope(), cursor, limit)

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        self.get_record(ref)
        return self._page(
            "assets",
            request_scope(ref.kind, ref.external_id),
            cursor,
            limit,
            "kind=? AND record_id=?",
            (ref.kind, ref.external_id),
            assets=True,
        )
