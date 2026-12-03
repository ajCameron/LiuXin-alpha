"""
Borrow a provider through a caller-owned admission policy without global state.

Why: plugin management can disable a Provider plugin while an instance of it is
already open, for example one a Core was composed with. Wrapping the instance
makes every new operation ask the policy first, so disabling takes effect at
the next call without a global registry, while a stream opened before the change
finishes normally. The plugin hosts (``plugins.provider_host`` and
``plugins.provider_sources``) wrap instances this way when given an admission
callback, such as ``PluginManager.policy.require``.

Example:
    >>> guarded = GuardedProvider(provider, lambda: policy.require("example", "stream"))  # doctest: +SKIP
    >>> with guarded.open_asset(ref) as stream:  # doctest: +SKIP
    ...     manager.change("disable", {"id": "provider:example"}, "disable")
    ...     stream.reader.read(5)  # the open stream still reads
    >>> with guarded.open_asset(ref):  # doctest: +SKIP
    ...     pass
    Traceback (most recent call last):
    PluginManagementError: ...

The wrapper also applies the registry's checks to the one provider: page and
identity validation, sanitized adapter failures and length-checked reads.
"""

from collections.abc import Callable
from contextlib import AbstractContextManager

from LiuXin_alpha.providers.api import (
    ExternalAssetDescriptor,
    ExternalIdentifier,
    ProviderAPI,
    ProviderAssetRef,
    ProviderAssetStream,
    ProviderCursor,
    ProviderDescription,
    ProviderPage,
    ProviderRecordRef,
    SourceRecord,
)
from LiuXin_alpha.providers.registry import ProviderRegistry


class GuardedProvider:
    """
    Check each new operation; an admitted stream retains its original lifetime.

    Reading ``description`` is passive and never asks the policy.

    Example:
        >>> guarded = GuardedProvider(provider, lambda: None)  # doctest: +SKIP
        >>> guarded.description == provider.description  # doctest: +SKIP
        True
    """

    def __init__(self, provider: ProviderAPI, admission: Callable[[], None]) -> None:
        """
        Capture the provider's description and route every call through a one-entry registry.

        The description is read once, here.

        Example:
            >>> guarded = GuardedProvider(provider, policy_check)  # doctest: +SKIP


        :param provider: Provider instance to borrow; its owner keeps its lifetime.
        :param admission: Callback run before each new operation; it raises to refuse.
        :return: None.
        :raises ValueError: If the provider does not satisfy the registry's contract checks.
        """
        self._description = provider.description
        self._registry = ProviderRegistry((provider,), admission=lambda _: admission())

    @property
    def description(self) -> ProviderDescription:
        """
        Return the description captured at construction, without asking the policy.

        Example:
            >>> guarded.description.provider_id  # doctest: +SKIP
            'stream'


        :return: The wrapped provider's description.
        """
        return self._description

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Ask the policy, then retrieve one record through the registry's checks.

        Example:
            >>> guarded.get_record(ProviderRecordRef("stream", "book", "1"))  # doctest: +SKIP


        :param ref: Reference to a record of the wrapped provider.
        :return: The record, with the same reference.
        :raises ProviderRecordNotFound: If the record is unknown.
        :raises ProviderContractError: If the provider returns another identity.
        """
        return self._registry.get_record(ref)

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Ask the policy, then search through the registry's checks.

        Example:
            >>> guarded.search("Austen", limit=20)  # doctest: +SKIP


        :param query: Nonempty search text.
        :param cursor: Continuation from a previous page of the same search, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ProviderUnsupported: If the provider does not advertise search.
        """
        return self._registry.search(
            self.description.provider_id, query, cursor=cursor, limit=limit
        )

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Ask the policy, then look up an identifier through the registry's checks.

        Example:
            >>> guarded.lookup(ExternalIdentifier("isbn", "9780141439518"))  # doctest: +SKIP


        :param identifier: Identifier to match.
        :param cursor: Continuation from a previous page of the same lookup, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ProviderUnsupported: If the provider does not advertise lookup.
        """
        return self._registry.lookup(
            self.description.provider_id, identifier, cursor=cursor, limit=limit
        )

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Ask the policy, then enumerate records through the registry's checks.

        Example:
            >>> guarded.enumerate_records(limit=500)  # doctest: +SKIP


        :param cursor: Continuation from a previous page, or None for the first.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of records.
        :raises ProviderUnsupported: If the provider does not advertise enumeration.
        """
        return self._registry.enumerate_records(
            self.description.provider_id, cursor=cursor, limit=limit
        )

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """
        Ask the policy, then list a record's asset advertisements through the registry's checks.

        Example:
            >>> guarded.assets(ProviderRecordRef("stream", "book", "1"))  # doctest: +SKIP


        :param ref: Record whose assets to list.
        :param cursor: Continuation from a previous page for the same record, or None.
        :param limit: Most descriptors to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of descriptors for that record.
        :raises ProviderUnsupported: If the provider does not advertise assets.
        """
        return self._registry.assets(ref, cursor=cursor, limit=limit)

    def browse(
        self,
        ref: ProviderRecordRef | None = None,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Ask the policy, then browse one level through the registry's checks.

        Example:
            >>> guarded.browse()  # doctest: +SKIP


        :param ref: Record whose children to list, or None for the root.
        :param cursor: Continuation from a previous page of the same node, or None.
        :param limit: Most records to return, from 1 to MAX_PAGE_SIZE.
        :return: A validated page of child records.
        :raises ProviderUnsupported: If the provider does not advertise browse.
        """
        return self._registry.browse(
            self.description.provider_id, ref, cursor=cursor, limit=limit
        )

    def open_asset(
        self, ref: ProviderAssetRef
    ) -> AbstractContextManager[ProviderAssetStream]:
        """
        Return a context that asks the policy on entry, then opens a checked stream.

        A refusal after the stream is open does not interrupt it.

        Example:
            >>> with guarded.open_asset(ProviderAssetRef("stream", "book")) as stream:  # doctest: +SKIP
            ...     data = stream.reader.read(65536)


        :param ref: Reference to an asset the provider advertised.
        :return: A context manager yielding a length-checked stream.
        :raises ProviderUnsupported: If the provider does not advertise open_asset.
        """
        return self._registry.open_asset(ref)
