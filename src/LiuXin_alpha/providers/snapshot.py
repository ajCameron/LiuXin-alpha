"""
An immutable, in-memory provider for explicitly supplied source snapshots.

This is a usable local implementation and a reference for external adapters, not
an importer or a full-text engine. Construction indexes identifiers; search scans
text claims. Large sources should implement the same contract over their own
indexed reader. Callers must use a new snapshot ID whenever snapshot data changes.

Example:
    >>> from LiuXin_alpha.providers.api import MetadataClaim, ProviderRecordRef
    >>> record = SourceRecord(ProviderRecordRef("demo", "book", "1"), claims=[MetadataClaim("title", "Emma")])
    >>> provider = SnapshotProvider(provider_id="demo", snapshot_id="v1", records=[record])
    >>> [r.ref.external_id for r in provider.search("emma").items]
    ['1']
"""

from collections import defaultdict
from collections.abc import Iterable
from types import MappingProxyType

from LiuXin_alpha.providers.api import (
    BaseProvider,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    Operation,
    ProviderCapabilities,
    ProviderCursor,
    ProviderCursorError,
    ProviderDescription,
    ProviderPage,
    ProviderRecordNotFound,
    ProviderRecordRef,
    SourceRecord,
)
from LiuXin_alpha.providers.api.models import has_type, page_size, text
from LiuXin_alpha.providers.paging import check_cursor, request_scope


class SnapshotProvider(BaseProvider):
    """
    Serve detached immutable records with deterministic, snapshot-bound pages.

    Pages are ordered by kind and external ID; cursors carry an offset and are
    bound to the snapshot ID.

    Example:
        >>> provider = SnapshotProvider(provider_id="demo", snapshot_id="v1", records=[])
        >>> provider.enumerate_records().status
        'complete'
    """

    def __init__(
        self,
        *,
        provider_id: str,
        snapshot_id: str,
        records: Iterable[SourceRecord],
        label: str = "Source snapshot",
        kind: str = "snapshot",
        assets: Iterable[ExternalAssetDescriptor] = (),
    ) -> None:
        """
        Validate and index the records and assets; the provider is immutable afterwards.

        Example:
            >>> SnapshotProvider(provider_id="demo", snapshot_id="", records=[])
            Traceback (most recent call last):
            ValueError: snapshot_id must be nonempty text without NUL.


        :param provider_id: Configured ID; every record must carry it.
        :param snapshot_id: Caller-chosen ID that must change whenever the data does.
        :param records: Records with unique references.
        :param label: Display label for the description.
        :param kind: Implementation kind for the description.
        :param assets: Advertisements, each for a record in this snapshot, unique per record.
        :return: None.
        :raises ValueError: If an ID is malformed, a record or asset belongs elsewhere,
            or an identity repeats.
        """
        text(snapshot_id, "snapshot_id")
        self._description = ProviderDescription(
            provider_id,
            kind,
            label,
            ProviderCapabilities(
                lookup=True, search=True, enumerate_records=True, assets=True
            ),
            snapshot_id,
        )
        record_map: dict[ProviderRecordRef, SourceRecord] = {}
        for record in records:
            if (
                not has_type(record, SourceRecord)
                or record.ref.provider_id != provider_id
            ):
                raise ValueError("Every record must belong to this source instance.")
            if record.ref in record_map:
                raise ValueError("Duplicate record identity in snapshot.")
            record_map[record.ref] = record
        self._records = MappingProxyType(record_map)
        self._ordered = tuple(
            sorted(record_map.values(), key=lambda r: (r.ref.kind, r.ref.external_id))
        )
        identifiers: dict[ExternalIdentifier, list[SourceRecord]] = defaultdict(list)
        for record in self._ordered:
            for identifier in set(record.identifiers):
                identifiers[identifier].append(record)
        self._identifiers = MappingProxyType(
            {key: tuple(value) for key, value in identifiers.items()}
        )
        asset_map: dict[ProviderRecordRef, list[ExternalAssetDescriptor]] = defaultdict(
            list
        )
        for asset in assets:
            if (
                not has_type(asset, ExternalAssetDescriptor)
                or asset.record_ref not in record_map
            ):
                raise ValueError(
                    "Every asset must advertise a record in this snapshot."
                )
            if any(
                previous.ref == asset.ref for previous in asset_map[asset.record_ref]
            ):
                raise ValueError("Duplicate asset identity for a source record.")
            asset_map[asset.record_ref].append(asset)
        self._assets = MappingProxyType(
            {
                key: tuple(sorted(value, key=lambda a: a.ref.external_id))
                for key, value in asset_map.items()
            }
        )

    @property
    def description(self) -> ProviderDescription:
        """
        Return cached source metadata without I/O.

        Example:
            >>> SnapshotProvider(provider_id="demo", snapshot_id="v1", records=[]).description.snapshot_id
            'v1'


        :return: The description built at construction.
        """
        return self._description

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Return the same record identity used by lookup, search and enumeration.

        Example:
            >>> provider.get_record(ProviderRecordRef("demo", "book", "1"))  # doctest: +SKIP


        :param ref: Reference to a record of this snapshot.
        :return: The record.
        :raises ProviderRecordNotFound: If the snapshot has no such record.
        """
        try:
            return self._records[ref]
        except KeyError:
            raise ProviderRecordNotFound(
                "Record is absent from this snapshot.", ref=ref
            ) from None

    def _page[T: SourceRecord | ExternalAssetDescriptor](
        self,
        items: tuple[T, ...],
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
    ) -> ProviderPage[T]:
        """
        Slice one page from an ordered result, continuing from the cursor's offset.

        Example:
            >>> provider._page(provider._ordered, "enumerate_records", request_scope(), None, 10)  # doctest: +SKIP


        :param items: Every result of the request, in page order.
        :param operation: Operation the page and its cursor belong to.
        :param scope: Request fingerprint from request_scope.
        :param cursor: Continuation from a previous page, or None.
        :param limit: Most items, from 1 to MAX_PAGE_SIZE.
        :return: A page with ``total_hint`` set to the number of results.
        :raises ProviderCursorError: If the cursor is misbound or its offset is
            malformed or out of range.
        """
        page_size(limit)
        description = self.description
        snapshot = description.snapshot_id
        assert snapshot is not None
        check_cursor(
            cursor,
            provider_id=description.provider_id,
            operation=operation,
            scope=scope,
            snapshot_id=snapshot,
        )
        offset = 0
        if cursor is not None:
            if (
                not cursor.token.isascii()
                or not cursor.token.isdecimal()
                or len(cursor.token) > 20
            ):
                raise ProviderCursorError("Invalid snapshot continuation offset.")
            offset = int(cursor.token)
            if not 0 < offset < len(items):
                raise ProviderCursorError(
                    "Snapshot continuation offset is out of range."
                )
        values = items[offset : offset + limit]
        end = offset + len(values)
        more = end < len(items)
        continuation = (
            ProviderCursor(
                description.provider_id, snapshot, operation, scope, str(end)
            )
            if more
            else None
        )
        return ProviderPage(
            description.provider_id,
            values,
            "more" if more else "complete",
            snapshot,
            continuation,
            len(items),
        )

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Traverse all records ordered by kind and exact external ID.

        Example:
            >>> provider.enumerate_records(limit=500)  # doctest: +SKIP


        :param cursor: Continuation from a previous page, or None for the first.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A page of records.
        """
        return self._page(
            self._ordered, "enumerate_records", request_scope(), cursor, limit
        )

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Match exact namespace/value pairs without silently normalizing source IDs.

        Example:
            >>> provider.lookup(ExternalIdentifier("isbn", "9780141439518"))  # doctest: +SKIP


        :param identifier: Identifier to match exactly.
        :param cursor: Continuation from a previous page of the same lookup, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A page of matching records.
        """
        return self._page(
            self._identifiers.get(identifier, ()),
            "lookup",
            request_scope(identifier.namespace, identifier.value),
            cursor,
            limit,
        )

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Match a Unicode case-folded substring in text claims, preserving record values.

        Only string claim values are searched; dates and numbers are not.

        Example:
            >>> provider.search("emma", limit=20)  # doctest: +SKIP


        :param query: Nonempty text to look for.
        :param cursor: Continuation from a previous page of the same search, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A page of matching records.
        :raises ValueError: If the query is empty or the limit is out of range.
        """
        text(query, "query")
        page_size(limit)
        needle = query.casefold()
        matches = tuple(
            record
            for record in self._ordered
            if any(
                isinstance(claim.value, str) and needle in claim.value.casefold()
                for claim in record.claims
            )
        )
        return self._page(matches, "search", request_scope(query), cursor, limit)

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """
        Page advertisements for an existing record, without reading any location.

        Example:
            >>> provider.assets(ProviderRecordRef("demo", "book", "1"))  # doctest: +SKIP


        :param ref: Record whose assets to list.
        :param cursor: Continuation from a previous page for the same record, or None.
        :param limit: Most descriptors to return, from 1 to MAX_PAGE_SIZE.
        :return: A page of descriptors ordered by asset ID.
        :raises ProviderRecordNotFound: If the record is not in the snapshot.
        """
        self.get_record(ref)
        return self._page(
            self._assets.get(ref, ()),
            "assets",
            request_scope(ref.kind, ref.external_id),
            cursor,
            limit,
        )
