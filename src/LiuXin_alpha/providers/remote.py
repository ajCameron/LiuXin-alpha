"""
Common paging and selected-asset mechanics for independently packaged sources."
"""

import json
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, cast

from .api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    ExternalLocation,
    MetadataClaim,
    ProviderAssetNotFound,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderCapabilities,
    ProviderCursor,
    ProviderCursorError,
    ProviderDescription,
    ProviderPage,
    ProviderRecordNotFound,
    ProviderRecordRef,
    ProviderUnsupported,
    SourceRecord,
)
from .api.models import Operation, page_size
from .http import HttpByteReader, HttpClient, check_media_type
from .paging import check_cursor, request_scope


def claims(
    field: str,
    values: Any,
    *,
    language: str | None = None,
    source_uri: str | None = None,
) -> tuple[MetadataClaim, ...]:
    """
    Preserve repeated primitive assertions, skipping absent/empty values.

    :param field:
    :param values:
    :param language:
    :param source_uri:
    :return:
    """
    if not isinstance(values, (list, tuple)):
        values = [values]
    return tuple(
        MetadataClaim(field, value, language=language, source_uri=source_uri)
        for value in cast(list[Any] | tuple[Any, ...], values)
        if type(value) in (str, bool, int, float) and value != ""
    )


def asset(
    ref: ProviderRecordRef,
    key: str,
    url: str,
    *,
    media_type: str | None = None,
    size: int | None = None,
    role: str = "publication",
    revision: str | None = None,
    filename: str | None = None,
) -> ExternalAssetDescriptor:
    """Bind an asset key to its source entity; opening revalidates the advertisement."""
    identity = json.dumps([ref.kind, ref.external_id, key], separators=(",", ":"))
    return ExternalAssetDescriptor(
        ProviderAssetRef(ref.provider_id, identity),
        ref,
        size_bytes=size,
        locations=(ExternalLocation("url", url),),
        suggested_filename=filename,
        media_type=media_type,
        roles=(role,),
        revision=revision,
    )


class RemoteProvider(BaseProvider):
    """Adapters implement source retrieval/search; no full-service enumeration."""

    def __init__(
        self, provider_id: str, kind: str, client: HttpClient, *, files: bool = True
    ) -> None:
        self.client = client
        self._description = ProviderDescription(
            provider_id,
            kind,
            kind,
            ProviderCapabilities(
                lookup=True, search=True, assets=files, remote=True, open_asset=files
            ),
        )

    @property
    def description(self) -> ProviderDescription:
        return self._description

    def load(
        self, kind: str, external_id: str
    ) -> tuple[SourceRecord, tuple[ExternalAssetDescriptor, ...]]:
        raise NotImplementedError

    def search_page(
        self, query: str, offset: int, limit: int
    ) -> tuple[tuple[SourceRecord, ...], int | None]:
        raise NotImplementedError

    def lookup_page(
        self, identifier: ExternalIdentifier, offset: int, limit: int
    ) -> tuple[tuple[SourceRecord, ...], int | None]:
        raise ProviderUnsupported("Identifier namespace is not supported.")

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        if ref.provider_id != self.description.provider_id:
            raise ProviderRecordNotFound("Record belongs to another configured source.")
        try:
            return self.load(ref.kind, ref.external_id)[0]
        except ProviderAssetNotFound:
            raise ProviderRecordNotFound("Source record is unavailable.") from None

    def offset(
        self,
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
    ) -> int:
        page_size(limit)
        check_cursor(
            cursor,
            provider_id=self.description.provider_id,
            snapshot_id=None,
            operation=operation,
            scope=scope,
        )
        if cursor is None:
            return 0
        if cursor.snapshot_id is not None:
            raise ProviderCursorError(
                "Live remote continuation cannot name a snapshot."
            )
        if (
            not cursor.token.isascii()
            or not cursor.token.isdecimal()
            or len(cursor.token) > 10
            or str(int(cursor.token)) != cursor.token
        ):
            raise ProviderCursorError("Invalid remote continuation.")
        return int(cursor.token)

    def page(
        self,
        operation: Operation,
        scope: str,
        items: Iterable[Any],
        next_offset: int | None,
    ) -> ProviderPage[Any]:
        pid = self.description.provider_id
        return ProviderPage(
            pid,
            tuple(items),
            "more" if next_offset is not None else "complete",
            None,
            ProviderCursor(pid, None, operation, scope, str(next_offset))
            if next_offset is not None
            else None,
        )

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        scope = request_scope(query)
        offset = self.offset("search", scope, cursor, limit)
        items, after = self.search_page(query, offset, limit)
        return self.page("search", scope, items, after)

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        scope = request_scope(identifier.namespace, identifier.value)
        offset = self.offset("lookup", scope, cursor, limit)
        items, after = self.lookup_page(identifier, offset, limit)
        return self.page("lookup", scope, items, after)

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        if ref.provider_id != self.description.provider_id:
            raise ProviderRecordNotFound("Record belongs to another configured source.")
        scope = request_scope(ref.kind, ref.external_id)
        offset = self.offset("assets", scope, cursor, limit)
        items = self.load(ref.kind, ref.external_id)[1]
        return self.page(
            "assets",
            scope,
            items[offset : offset + limit],
            offset + limit if offset + limit < len(items) else None,
        )

    @contextmanager
    def open_asset(self, ref: ProviderAssetRef) -> Generator[ProviderAssetStream]:
        if ref.provider_id != self.description.provider_id:
            raise ProviderAssetNotFound("Asset belongs to another configured source.")
        try:
            kind, identity, _key = json.loads(ref.external_id)
            if not isinstance(kind, str) or not isinstance(identity, str):
                raise ValueError
        except ValueError, TypeError:
            raise ProviderAssetNotFound("Invalid source asset identity.") from None
        items = self.load(kind, identity)[1]
        selected = next((item for item in items if item.ref == ref), None)
        if selected is None:
            raise ProviderAssetNotFound("Asset is not advertised by its source record.")
        with self.client.open(selected.locations[0].locator) as response:
            check_media_type(response.headers, selected.media_type)
            length = response.headers.get("Content-Length")
            if length is not None:
                if not length.isdecimal():
                    raise ProviderAssetNotFound("Source returned an invalid length.")
                if selected.size_bytes is not None and selected.size_bytes != int(
                    length
                ):
                    raise ProviderAssetNotFound("Source asset size changed.")
                selected = replace(selected, size_bytes=int(length))
            yield ProviderAssetStream(selected, HttpByteReader(response))
