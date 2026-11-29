"""An immutable, in-memory provider for explicitly supplied source snapshots.

This is a usable local implementation and a reference for external adapters, not
an importer or a full-text engine. Construction indexes identifiers; search scans
text claims. Large sources should implement the same contract over their own
indexed reader. Callers must use a new snapshot ID whenever snapshot data changes.
"""

from collections import defaultdict
from collections.abc import Iterable
from types import MappingProxyType

from .api import (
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
from .api.models import has_type, page_size, text
from .paging import check_cursor, request_scope


class SnapshotProvider(BaseProvider):
    """Serve detached immutable records with deterministic, snapshot-bound pages."""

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
        """Return cached source metadata without I/O."""
        return self._description

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """Return the same record identity used by lookup, search and enumeration."""
        try:
            return self._records[ref]
        except KeyError:
            raise ProviderRecordNotFound(
                "Record is absent from this snapshot."
            ) from None

    def _page[T: SourceRecord | ExternalAssetDescriptor](
        self,
        items: tuple[T, ...],
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
    ) -> ProviderPage[T]:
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
        """Traverse all records ordered by kind and exact external ID."""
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
        """Match exact namespace/value pairs without silently normalizing source IDs."""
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
        """Match a Unicode case-folded substring in text claims, preserving record values."""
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
        """Page advertisements for an existing record, without reading any location."""
        self.get_record(ref)
        return self._page(
            self._assets.get(ref, ()),
            "assets",
            request_scope(ref.kind, ref.external_id),
            cursor,
            limit,
        )
