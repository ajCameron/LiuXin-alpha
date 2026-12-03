"""
Compose configured provider instances and enforce their public read boundary.

The registry is immutable after construction. Construction borrows instances,
starts no resources and performs no discovery; it never owns Provider lifetime.
Explicit asset contexts open and close their per-read source resources. Core
serializes named queries; standalone callers must follow each adapter's concurrency
contract. Unexpected adapter exceptions are chained locally, not exposed as text.
"""

from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, contextmanager
from types import MappingProxyType

from .api import (
    AssetProviderAPI,
    ExternalAssetDescriptor,
    ExternalIdentifier,
    Operation,
    ProviderAPI,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderBrowseAPI,
    ProviderByteReader,
    ProviderContractError,
    ProviderCursor,
    ProviderDescription,
    ProviderError,
    ProviderNotFound,
    ProviderPage,
    ProviderRecordRef,
    ProviderUnavailable,
    ProviderUnsupported,
    SourceRecord,
)
from .api.models import has_type, page_size, text, token
from .paging import check_cursor, request_scope


def _run_provider[T](call: Callable[[], T]) -> T:
    try:
        return call()
    except ProviderError:
        raise
    except Exception as exc:
        raise ProviderUnavailable("Provider operation failed.") from exc


class _CheckedReader:
    """Enforce bounded reads, lifetime and declared length without buffering a file."""

    def __init__(self, reader: ProviderByteReader, expected_size: int | None) -> None:
        self._reader = reader
        self._expected_size = expected_size
        self._count = 0
        self.closed = False

    def read(self, size: int, /) -> bytes:
        if self.closed:
            raise ValueError("Asset stream is closed.")
        if type(size) is not int or size <= 0:
            raise ValueError("Asset reads require a positive byte count.")
        value = _run_provider(lambda: self._reader.read(size))
        if not has_type(value, bytes) or len(value) > size:
            raise ProviderContractError("Provider returned an invalid byte chunk.")
        self._count += len(value)
        if self._expected_size is not None and (
            self._count > self._expected_size
            or (not value and self._count != self._expected_size)
        ):
            raise ProviderUnavailable(
                "Source asset length differs from its description."
            )
        return value


# Todo: Wire this into the central plugin registry
class ProviderRegistry:
    """Bind unique configured IDs to borrowed implementations, with passive discovery."""

    def __init__(
        self,
        providers: Iterable[ProviderAPI] = (),
        *,
        admission: Callable[[ProviderDescription], None] | None = None,
    ) -> None:
        self._admission = admission
        entries: dict[str, tuple[ProviderDescription, ProviderAPI]] = {}
        for provider in providers:
            description = provider.description
            if not has_type(description, ProviderDescription):
                raise ValueError("Provider description must use the host API contract.")
            if description.provider_id in entries:
                raise ValueError("Duplicate configured provider ID.")
            for name in (
                "get_record",
                "lookup",
                "search",
                "enumerate_records",
                "assets",
            ):
                if not callable(getattr(provider, name, None)):
                    raise ValueError(f"Provider must implement {name}.")
            entries[description.provider_id] = description, provider
            if description.capabilities.open_asset and not isinstance(
                provider, AssetProviderAPI
            ):
                raise ValueError("Asset-capable provider must implement open_asset.")
            if description.capabilities.browse and not isinstance(
                provider, ProviderBrowseAPI
            ):
                raise ValueError("Browsing provider must implement browse.")
        self._entries = MappingProxyType(entries)

    def descriptions(self) -> tuple[ProviderDescription, ...]:
        """List captured descriptors without calling implementations again."""
        return tuple(self._entries[key][0] for key in sorted(self._entries))

    def describe(self, provider_id: str) -> ProviderDescription:
        """Describe one configured source; missing IDs have a typed outcome."""
        return self._entry(provider_id, admit=False)[0]

    def _entry(
        self, provider_id: str, *, admit: bool = True
    ) -> tuple[ProviderDescription, ProviderAPI]:
        token(provider_id, "provider_id")
        try:
            entry = self._entries[provider_id]
        except KeyError:
            raise ProviderNotFound("Provider instance is not configured.") from None
        if admit and self._admission is not None:
            self._admission(entry[0])
        return entry

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """Retrieve one exact identity and reject a mismatched source response."""
        if not has_type(ref, ProviderRecordRef):
            raise ValueError("ref must be a ProviderRecordRef.")
        _, provider = self._entry(ref.provider_id)
        record = _run_provider(lambda: provider.get_record(ref))
        if not has_type(record, SourceRecord) or record.ref != ref:
            raise ProviderContractError(
                "Provider returned a different record identity."
            )
        return record

    @contextmanager
    def open_asset(self, ref: ProviderAssetRef) -> Generator[ProviderAssetStream]:
        """Borrow a checked stream, closing it on every exit; never publish bytes.

        This local capability is intentionally absent from wire query endpoints.
        Consumers must authorize acquisition and finish it within this context.
        Unexpected adapter failures are sanitized even during reads and cleanup.
        """
        if not has_type(ref, ProviderAssetRef):
            raise ValueError("ref must be a ProviderAssetRef.")
        description, provider = self._entry(ref.provider_id)
        if not description.capabilities.open_asset or not isinstance(
            provider, AssetProviderAPI
        ):
            raise ProviderUnsupported("Provider does not support open_asset.")
        stack = ExitStack()
        try:
            opened = _run_provider(
                lambda: stack.enter_context(provider.open_asset(ref))
            )
            if (
                not has_type(opened, ProviderAssetStream)
                or not has_type(opened.asset, ExternalAssetDescriptor)
                or opened.asset.ref != ref
                or not callable(getattr(opened.reader, "read", None))
            ):
                raise ProviderContractError(
                    "Provider returned an invalid asset stream."
                )
            reader = _CheckedReader(opened.reader, opened.asset.size_bytes)
            try:
                yield ProviderAssetStream(opened.asset, reader)
            finally:
                reader.closed = True
        finally:
            _run_provider(stack.close)

    def _page[T: SourceRecord | ExternalAssetDescriptor](
        self,
        provider_id: str,
        operation: Operation,
        scope: str,
        cursor: ProviderCursor | None,
        limit: int,
        call: Callable[[ProviderAPI], ProviderPage[T]],
        item_type: type[T],
    ) -> ProviderPage[T]:
        page_size(limit)
        description, provider = self._entry(provider_id)
        if not getattr(description.capabilities, operation):
            raise ProviderUnsupported(f"Provider does not support {operation}.")
        check_cursor(
            cursor,
            provider_id=provider_id,
            operation=operation,
            scope=scope,
            snapshot_id=description.snapshot_id,
        )
        page = _run_provider(lambda: call(provider))
        if (
            not has_type(page, ProviderPage)
            or page.provider_id != provider_id
            or len(page.items) > limit
        ):
            raise ProviderContractError(
                "Provider returned an invalid or oversized page."
            )
        if any(not has_type(item, item_type) for item in page.items):
            raise ProviderContractError("Provider returned the wrong page item type.")
        snapshot = description.snapshot_id if cursor is None else cursor.snapshot_id
        if snapshot is not None and page.snapshot_id != snapshot:
            raise ProviderContractError("Provider changed snapshot during traversal.")
        if page.next_cursor is not None:
            try:
                check_cursor(
                    page.next_cursor,
                    provider_id=provider_id,
                    operation=operation,
                    scope=scope,
                    snapshot_id=page.snapshot_id,
                )
            except ProviderError as exc:
                raise ProviderContractError(
                    "Provider returned a misbound cursor."
                ) from exc
            if page.next_cursor == cursor:
                raise ProviderContractError("Provider returned a non-advancing cursor.")
        return page

    def browse(
        self,
        provider_id: str,
        ref: ProviderRecordRef | None = None,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """Navigate one source's hierarchy, preserving ordinary page validation."""
        if ref is not None and (
            not has_type(ref, ProviderRecordRef) or ref.provider_id != provider_id
        ):
            raise ValueError("Browse reference must belong to this provider.")

        def call(provider: ProviderAPI) -> ProviderPage[SourceRecord]:
            if not isinstance(provider, ProviderBrowseAPI):
                raise ProviderUnsupported("Provider does not support browse.")
            return provider.browse(ref, cursor=cursor, limit=limit)

        return self._page(
            provider_id,
            "browse",
            request_scope("root")
            if ref is None
            else request_scope("ref", ref.kind, ref.external_id),
            cursor,
            limit,
            call,
            SourceRecord,
        )

    def search(
        self,
        provider_id: str,
        query: str,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """Search one configured source with bounded continuation."""
        text(query, "query")
        return self._page(
            provider_id,
            "search",
            request_scope(query),
            cursor,
            limit,
            lambda p: p.search(query, cursor=cursor, limit=limit),
            SourceRecord,
        )

    def lookup(
        self,
        provider_id: str,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """Find source records by a typed identifier."""
        if not has_type(identifier, ExternalIdentifier):
            raise ValueError("identifier must be an ExternalIdentifier.")
        return self._page(
            provider_id,
            "lookup",
            request_scope(identifier.namespace, identifier.value),
            cursor,
            limit,
            lambda p: p.lookup(identifier, cursor=cursor, limit=limit),
            SourceRecord,
        )

    def enumerate_records(
        self,
        provider_id: str,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """Traverse source entities within the implementation's snapshot contract."""
        return self._page(
            provider_id,
            "enumerate_records",
            request_scope(),
            cursor,
            limit,
            lambda p: p.enumerate_records(cursor=cursor, limit=limit),
            SourceRecord,
        )

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """Return advertisements only; no Storage or network acquisition occurs here."""
        if not has_type(ref, ProviderRecordRef):
            raise ValueError("ref must be a ProviderRecordRef.")
        page = self._page(
            ref.provider_id,
            "assets",
            request_scope(ref.kind, ref.external_id),
            cursor,
            limit,
            lambda p: p.assets(ref, cursor=cursor, limit=limit),
            ExternalAssetDescriptor,
        )
        if any(asset.record_ref != ref for asset in page.items):
            raise ProviderContractError(
                "Asset advertisement belongs to another record."
            )
        return page
