"""
Compose configured provider instances and enforce their public read boundary.

The registry is immutable after construction. Construction borrows instances,
starts no resources and performs no discovery; it never owns Provider lifetime.
Explicit asset contexts open and close their per-read source resources. Core
serializes named queries; standalone callers must follow each adapter's concurrency
contract. Unexpected adapter exceptions are chained locally, not exposed as text.

Example:
    >>> registry = ProviderRegistry((provider,))  # doctest: +SKIP
    >>> page = registry.search("local-books", "Austen", limit=20)  # doctest: +SKIP
"""

from collections.abc import Callable, Generator, Iterable
from contextlib import ExitStack, contextmanager
from types import MappingProxyType

from LiuXin_alpha.providers.api import (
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
from LiuXin_alpha.providers.api.models import has_type, page_size, text, token
from LiuXin_alpha.providers.paging import check_cursor, request_scope


def _run_provider[T](call: Callable[[], T]) -> T:
    """
    Run an adapter call, turning any non-Provider exception into ProviderUnavailable.

    The original exception is chained for local diagnosis; its text, which may
    hold credentials or URLs, is not in the new message.

    Example:
        >>> _run_provider(lambda: 1 / 0)
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderUnavailable: Provider operation failed.


    :param call: Zero-argument callable that invokes the adapter.
    :return: The call's result.
    :raises ProviderError: The adapter's own ProviderError, unchanged.
    :raises ProviderUnavailable: For any other exception from the call.
    """
    try:
        return call()
    except ProviderError:
        raise
    except Exception as exc:
        raise ProviderUnavailable("Provider operation failed.") from exc


class _CheckedReader:
    """
    Enforce bounded reads, lifetime and declared length without buffering a file.

    Example:
        >>> import io
        >>> reader = _CheckedReader(io.BytesIO(b"hello"), 5)
        >>> reader.read(10), reader.read(10)
        (b'hello', b'')
    """

    def __init__(self, reader: ProviderByteReader, expected_size: int | None) -> None:
        """
        Wrap an adapter's reader with a byte count and an open flag.

        Example:
            >>> import io
            >>> _CheckedReader(io.BytesIO(b""), None).closed
            False


        :param reader: The adapter's reader for one opened asset.
        :param expected_size: Size the descriptor advertised, or None if unknown.
        :return: None.
        """
        self._reader = reader
        self._expected_size = expected_size
        self._count = 0
        self.closed = False

    def read(self, size: int, /) -> bytes:
        """
        Read one bounded chunk and check it against the advertised size.

        Example:
            >>> import io
            >>> reader = _CheckedReader(io.BytesIO(b"hello"), 9)
            >>> reader.read(10)
            b'hello'
            >>> reader.read(10)
            Traceback (most recent call last):
            LiuXin_alpha.providers.api.errors.ProviderUnavailable: Source asset length differs from its description.


        :param size: Positive maximum number of bytes to return.
        :return: Between one and ``size`` bytes, or empty bytes at end of file.
        :raises ValueError: If the stream's context has exited or size is not positive.
        :raises ProviderContractError: If the adapter returns non-bytes or too many bytes.
        :raises ProviderUnavailable: If the running total exceeds the advertised size,
            or end of file comes before it, or the adapter fails.
        """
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
#   Review note (2026-12-03): plugin management already gates Providers through
#   GuardedProvider (admission=PluginManager.policy.require), and
#   plugins.provider_sources opens configured instances. This registry is a
#   per-Core composition of borrowed instances and performs no discovery, by
#   design. Open question: should Core open the enabled, configured Providers
#   itself, instead of receiving them from create_core's caller?
class ProviderRegistry:
    """
    Bind unique configured IDs to borrowed implementations, with passive discovery.

    "Passive" means descriptions are captured once and listed without calling the
    providers again. Every operation validates what the provider returns: page
    bounds and status, identities, item types, snapshot and cursor bindings.

    Example:
        >>> registry = ProviderRegistry((provider,))  # doctest: +SKIP
        >>> [d.provider_id for d in registry.descriptions()]  # doctest: +SKIP
        ['local-books']
    """

    def __init__(
        self,
        providers: Iterable[ProviderAPI] = (),
        *,
        admission: Callable[[ProviderDescription], None] | None = None,
    ) -> None:
        """
        Capture each provider's description and check it implements what it advertises.

        Example:
            >>> registry = ProviderRegistry((provider,), admission=check)  # doctest: +SKIP


        :param providers: Borrowed provider instances; their owners keep their lifetime.
        :param admission: Callback run with the description before each operation,
            or None to admit everything; it raises to refuse.
        :return: None.
        :raises ValueError: If a description is not a ProviderDescription, an ID
            repeats, a required method is missing, or an advertised optional
            capability (open_asset, browse) is not implemented.
        """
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
        """
        List captured descriptors without calling implementations again.

        Example:
            >>> ProviderRegistry().descriptions()
            ()


        :return: Descriptions ordered by provider ID.
        """
        return tuple(self._entries[key][0] for key in sorted(self._entries))

    def describe(self, provider_id: str) -> ProviderDescription:
        """
        Describe one configured source; missing IDs have a typed outcome.

        Describing does not ask the admission callback.

        Example:
            >>> ProviderRegistry().describe("missing")
            Traceback (most recent call last):
            LiuXin_alpha.providers.api.errors.ProviderNotFound: Provider instance is not configured.


        :param provider_id: Configured provider ID.
        :return: That provider's captured description.
        :raises ValueError: If the ID is not a vocabulary token.
        :raises ProviderNotFound: If no provider has that ID.
        """
        return self._entry(provider_id, admit=False)[0]

    def _entry(
        self, provider_id: str, *, admit: bool = True
    ) -> tuple[ProviderDescription, ProviderAPI]:
        """
        Find a configured provider and, for an operation, ask the admission callback.

        Example:
            >>> description, provider = registry._entry("local-books")  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param admit: Whether to run the admission callback; False for descriptions.
        :return: The captured description and the provider.
        :raises ValueError: If the ID is not a vocabulary token.
        :raises ProviderNotFound: If no provider has that ID.
        """
        token(provider_id, "provider_id")
        try:
            entry = self._entries[provider_id]
        except KeyError:
            raise ProviderNotFound("Provider instance is not configured.") from None
        if admit and self._admission is not None:
            self._admission(entry[0])
        return entry

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Retrieve one exact identity and reject a mismatched source response.

        Example:
            >>> registry.get_record(ProviderRecordRef("local-books", "book", "1"))  # doctest: +SKIP


        :param ref: Reference to a record; its provider ID selects the provider.
        :return: The record, with exactly this reference.
        :raises ValueError: If ref is not a ProviderRecordRef.
        :raises ProviderNotFound: If its provider is not configured.
        :raises ProviderContractError: If the provider returns another identity.
        :raises ProviderUnavailable: If the adapter fails unexpectedly.
        """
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
        """
        Borrow a checked stream, closing it on every exit; never publish bytes.

        This local capability is intentionally absent from wire query endpoints.
        Consumers must authorize acquisition and finish it within this context.
        Unexpected adapter failures are sanitized even during reads and cleanup.
        Reads after the context exits raise ValueError.

        Example:
            >>> with registry.open_asset(ProviderAssetRef("local-books", "1/epub")) as stream:  # doctest: +SKIP
            ...     data = stream.reader.read(65536)


        :param ref: Reference to an advertised asset; its provider ID selects the provider.
        :return: A generator-based context manager yielding a length-checked stream.
        :raises ValueError: If ref is not a ProviderAssetRef.
        :raises ProviderUnsupported: If the provider does not advertise open_asset.
        :raises ProviderContractError: If the provider opens a different asset or
            returns an invalid stream.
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
        """
        Run one paged operation with the registry's checks before and after.

        Before: the limit, admission, the advertised capability and the incoming
        cursor's bindings. After: the page's provider, size, item type, snapshot,
        and a next cursor that is bound to this request and advances.

        Example:
            >>> registry._page("opds", "search", scope, None, 20, call, SourceRecord)  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param operation: Operation name, which is also the capability flag.
        :param scope: Request fingerprint from request_scope.
        :param cursor: Incoming continuation, or None.
        :param limit: Most items, from 1 to MAX_PAGE_SIZE.
        :param call: Invokes the operation on the selected provider.
        :param item_type: Type every page item must have.
        :return: The provider's page, validated.
        :raises ProviderUnsupported: If the capability is not advertised.
        :raises ProviderCursorError: If the incoming cursor is misbound.
        :raises ProviderContractError: If the returned page breaks the contract.
        """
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
        """
        Navigate one source's hierarchy, preserving ordinary page validation.

        Example:
            >>> root = registry.browse("opds")  # doctest: +SKIP
            >>> registry.browse("opds", root.items[0].ref)  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param ref: Record of that provider whose children to list, or None for the root.
        :param cursor: Continuation from a previous page of the same node, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of child records.
        :raises ValueError: If ref belongs to another provider.
        :raises ProviderUnsupported: If the provider does not support browse.
        """
        if ref is not None and (
            not has_type(ref, ProviderRecordRef) or ref.provider_id != provider_id
        ):
            raise ValueError("Browse reference must belong to this provider.")

        def call(provider: ProviderAPI) -> ProviderPage[SourceRecord]:
            """
            Browse on the selected provider if it implements browse.

            Example:
                >>> call(provider)  # doctest: +SKIP


            :param provider: The selected provider.
            :return: The provider's page.
            :raises ProviderUnsupported: If it does not implement ProviderBrowseAPI.
            """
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
        """
        Search one configured source with bounded continuation.

        Example:
            >>> registry.search("opds", "Austen", limit=20)  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param query: Nonempty search text.
        :param cursor: Continuation from a previous page of the same search, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ValueError: If the query is empty or the limit is out of range.
        :raises ProviderUnsupported: If the provider does not advertise search.
        """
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
        """
        Find source records by a typed identifier.

        Example:
            >>> registry.lookup("openlibrary", ExternalIdentifier("isbn", "9780141439518"))  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param identifier: Identifier to match.
        :param cursor: Continuation from a previous page of the same lookup, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ValueError: If identifier is not an ExternalIdentifier.
        :raises ProviderUnsupported: If the provider does not advertise lookup.
        """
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
        """
        Traverse source entities within the implementation's snapshot contract.

        Example:
            >>> registry.enumerate_records("local-books", limit=500)  # doctest: +SKIP


        :param provider_id: Configured provider ID.
        :param cursor: Continuation from a previous page, or None for the first.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ProviderUnsupported: If the provider does not advertise enumeration.
        :raises ProviderContractError: If the snapshot changes during traversal.
        """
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
        """
        Return advertisements only; no Storage or network acquisition occurs here.

        Example:
            >>> registry.assets(ProviderRecordRef("gutenberg", "ebook", "1342"))  # doctest: +SKIP


        :param ref: Record whose assets to list; its provider ID selects the provider.
        :param cursor: Continuation from a previous page for the same record, or None.
        :param limit: Most descriptors to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of descriptors, all for this record.
        :raises ValueError: If ref is not a ProviderRecordRef.
        :raises ProviderUnsupported: If the provider does not advertise assets.
        :raises ProviderContractError: If a descriptor belongs to another record.
        """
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
