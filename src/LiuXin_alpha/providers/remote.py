"""
Common paging and selected-asset mechanics for independently packaged sources.

A remote adapter subclasses RemoteProvider and implements ``load`` and
``search_page`` (and ``lookup_page`` if it supports identifiers); offsets,
cursors, pages and asset opening come from here. claims and asset build the
records those methods return.

Example:
    >>> [c.value for c in claims("subject", ["Fiction", "", None, "Romance"])]
    ['Fiction', 'Romance']
"""

import json
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import replace
from typing import Any, cast

from LiuXin_alpha.providers.api import (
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
from LiuXin_alpha.providers.api.models import Operation, page_size
from LiuXin_alpha.providers.http import HttpByteReader, HttpClient, check_media_type
from LiuXin_alpha.providers.paging import check_cursor, request_scope


def claims(
    field: str,
    values: Any,
    *,
    language: str | None = None,
    source_uri: str | None = None,
) -> tuple[MetadataClaim, ...]:
    """
    Preserve repeated primitive assertions, skipping absent/empty values.

    A single value is treated as a list of one. Only str, bool, int and float
    values become claims; None, empty strings, objects and nested lists are
    skipped.

    Example:
        >>> claims("title", "Emma", language="en")[0].language
        'en'


    :param field: Claim field token, such as ``title``.
    :param values: One value or a list or tuple of values, as decoded from JSON.
    :param language: Language of the values, or None.
    :param source_uri: Source document the values came from, or None.
    :return: One claim per kept value, in order.
    :raises ValueError: If the field is not a token or a kept value fails the claim contract.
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
    """
    Bind an asset key to its source entity; opening revalidates the advertisement.

    The asset's external ID is the JSON list ``[kind, external_id, key]``, which
    open_asset decodes to reload the record and find the advertisement again.

    Example:
        >>> from LiuXin_alpha.providers.api import ProviderRecordRef
        >>> record = ProviderRecordRef("openlibrary", "edition", "OL7353617M")
        >>> asset(record, "cover", "https://covers.openlibrary.org/b/id/1-L.jpg", role="cover").ref.external_id
        '["edition","OL7353617M","cover"]'


    :param ref: Record the asset belongs to.
    :param key: Name for the asset, unique within the record.
    :param url: Source URL, on one of the client's configured origins.
    :param media_type: Advertised media type, or None.
    :param size: Advertised size in bytes, or None.
    :param role: Role token, such as ``publication`` or ``cover``.
    :param revision: Source revision of the advertisement, or None.
    :param filename: Suggested file name, or None.
    :return: The asset descriptor.
    :raises ValueError: If a value fails the descriptor contract.
    """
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
    """
    Adapters implement source retrieval/search; no full-service enumeration.

    Pages are live: cursors carry a numeric offset and no snapshot, so results
    can shift if the service changes between requests.

    Example:
        >>> class Library(RemoteProvider):  # doctest: +SKIP
        ...     def load(self, kind, external_id): ...
        ...     def search_page(self, query, offset, limit): ...
        >>> provider = Library("openlibrary", "openlibrary", HttpClient(("https://openlibrary.org",)))  # doctest: +SKIP
    """

    def __init__(
        self, provider_id: str, kind: str, client: HttpClient, *, files: bool = True
    ) -> None:
        """
        Describe a live remote source with lookup, search and, optionally, files.

        Example:
            >>> provider = Library("openlibrary", "openlibrary", client, files=False)  # doctest: +SKIP


        :param provider_id: Configured ID of this instance.
        :param kind: Implementation kind, also used as the label.
        :param client: HTTP client limited to the service's origins.
        :param files: Whether to advertise assets and open_asset.
        :return: None.
        :raises ValueError: If the ID or kind is not a vocabulary token.
        """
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
        """
        Return the description built at construction.

        Example:
            >>> provider.description.capabilities.remote  # doctest: +SKIP
            True


        :return: The description.
        """
        return self._description

    def load(
        self, kind: str, external_id: str
    ) -> tuple[SourceRecord, tuple[ExternalAssetDescriptor, ...]]:
        """
        Fetch one source entity and its asset advertisements; adapters implement this.

        Example:
            >>> record, assets = provider.load("edition", "OL7353617M")  # doctest: +SKIP


        :param kind: Record kind.
        :param external_id: Source identity within that kind.
        :return: The record and its advertised assets.
        :raises ProviderAssetNotFound: If the source has no such entity; get_record
            reports it as ProviderRecordNotFound.
        :raises NotImplementedError: Here, until an adapter overrides it.
        """
        raise NotImplementedError

    def search_page(
        self, query: str, offset: int, limit: int
    ) -> tuple[tuple[SourceRecord, ...], int | None]:
        """
        Fetch one page of search results; adapters implement this.

        Example:
            >>> records, next_offset = provider.search_page("Austen", 0, 20)  # doctest: +SKIP


        :param query: Search text.
        :param offset: Results to skip.
        :param limit: Most records to return.
        :return: The records and the next page's offset, or None when this is the last.
        :raises NotImplementedError: Here, until an adapter overrides it.
        """
        raise NotImplementedError

    def lookup_page(
        self, identifier: ExternalIdentifier, offset: int, limit: int
    ) -> tuple[tuple[SourceRecord, ...], int | None]:
        """
        Fetch one page of identifier matches; adapters override this for namespaces they support.

        Example:
            >>> records, next_offset = provider.lookup_page(ExternalIdentifier("isbn", "9780141439518"), 0, 20)  # doctest: +SKIP


        :param identifier: Identifier to match.
        :param offset: Results to skip.
        :param limit: Most records to return.
        :return: The records and the next page's offset, or None when this is the last.
        :raises ProviderUnsupported: Here, for every namespace.
        """
        raise ProviderUnsupported("Identifier namespace is not supported.")

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Load one record through the adapter.

        Example:
            >>> provider.get_record(ProviderRecordRef("openlibrary", "edition", "OL7353617M"))  # doctest: +SKIP


        :param ref: Reference to a record of this provider.
        :return: The record.
        :raises ProviderRecordNotFound: If it belongs to another provider or the
            source has no such entity.
        """
        if ref.provider_id != self.description.provider_id:
            raise ProviderRecordNotFound(
                "Record belongs to another configured source.", ref=ref
            )
        try:
            return self.load(ref.kind, ref.external_id)[0]
        except ProviderAssetNotFound:
            raise ProviderRecordNotFound(
                "Source record is unavailable.", ref=ref
            ) from None

    def offset(
        self,
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
    ) -> int:
        """
        Check a live cursor's bindings and return the offset it carries.

        Example:
            >>> provider.offset("search", request_scope("Austen"), None, 20)  # doctest: +SKIP
            0


        :param operation: Operation the cursor must belong to.
        :param scope: Request fingerprint the cursor must carry.
        :param cursor: Continuation from a previous page, or None for offset 0.
        :param limit: Requested page size, checked here.
        :return: The offset to request.
        :raises ProviderCursorError: If the cursor is misbound, names a snapshot,
            or its token is not a canonical decimal of at most ten digits.
        """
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
        """
        Build a live page, with a cursor carrying the next offset when there is one.

        Example:
            >>> provider.page("search", request_scope("Austen"), records, 20)  # doctest: +SKIP


        :param operation: Operation the page belongs to.
        :param scope: Request fingerprint for the cursor.
        :param items: The page's records or descriptors.
        :param next_offset: Offset of the next page, or None when complete.
        :return: The page.
        :raises ValueError: If the items break the page contract.
        """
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
        """
        Search the service through search_page.

        Example:
            >>> provider.search("Austen", limit=20)  # doctest: +SKIP


        :param query: Search text.
        :param cursor: Continuation from a previous page of the same search, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of records.
        """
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
        """
        Look up an identifier through lookup_page.

        Example:
            >>> provider.lookup(ExternalIdentifier("isbn", "9780141439518"))  # doctest: +SKIP


        :param identifier: Identifier to match.
        :param cursor: Continuation from a previous page of the same lookup, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of records.
        :raises ProviderUnsupported: If the adapter does not support the namespace.
        """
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
        """
        Page the asset advertisements that load returns for one record.

        Each page reloads the record, so advertisements reflect the service now.

        Example:
            >>> provider.assets(ProviderRecordRef("openlibrary", "edition", "OL7353617M"))  # doctest: +SKIP


        :param ref: Record whose assets to list.
        :param cursor: Continuation from a previous page for the same record, or None.
        :param limit: Most descriptors to return, from 1 to MAX_PAGE_SIZE.
        :return: A live page of descriptors.
        :raises ProviderRecordNotFound: If the record belongs to another provider.
        """
        if ref.provider_id != self.description.provider_id:
            raise ProviderRecordNotFound(
                "Record belongs to another configured source.", ref=ref
            )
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
        """
        Reload the record, find the advertisement again and stream its first location.

        An advertisement the service no longer makes cannot be opened. The response
        must match the advertised media type and, when both are known, its size.

        Example:
            >>> with provider.open_asset(ref) as stream:  # doctest: +SKIP
            ...     data = stream.reader.read(65536)


        :param ref: Asset reference built by ``asset``.
        :return: A context manager yielding the stream; the response closes on exit.
        :raises ProviderAssetNotFound: If the reference is malformed or foreign, the
            advertisement is gone, or the response's length is invalid or changed.
        :raises ProviderUnavailable: If the media type differs or the request fails.
        """
        if ref.provider_id != self.description.provider_id:
            raise ProviderAssetNotFound(
                "Asset belongs to another configured source.", ref=ref
            )
        try:
            kind, identity, _key = json.loads(ref.external_id)
            if not isinstance(kind, str) or not isinstance(identity, str):
                raise ValueError
        except ValueError, TypeError:
            raise ProviderAssetNotFound(
                "Invalid source asset identity.", ref=ref
            ) from None
        items = self.load(kind, identity)[1]
        selected = next((item for item in items if item.ref == ref), None)
        if selected is None:
            raise ProviderAssetNotFound(
                "Asset is not advertised by its source record.", ref=ref
            )
        with self.client.open(selected.locations[0].locator) as response:
            check_media_type(response.headers, selected.media_type)
            length = response.headers.get("Content-Length")
            if length is not None:
                if not length.isdecimal():
                    raise ProviderAssetNotFound(
                        "Source returned an invalid length.", ref=ref
                    )
                if selected.size_bytes is not None and selected.size_bytes != int(
                    length
                ):
                    raise ProviderAssetNotFound("Source asset size changed.", ref=ref)
                selected = replace(selected, size_bytes=int(length))
            yield ProviderAssetStream(selected, HttpByteReader(response))
