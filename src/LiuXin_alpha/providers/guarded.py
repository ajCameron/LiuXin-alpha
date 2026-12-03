

# Todo: Not clear why you'd want to do this - examples?
"""
Borrow a provider through a caller-owned admission policy without global state.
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
    """

    def __init__(self, provider: ProviderAPI, admission: Callable[[], None]) -> None:
        """
        Startup.

        :param provider:
        :param admission:
        """
        self._description = provider.description
        self._registry = ProviderRegistry((provider,), admission=lambda _: admission())

    # Todo: Dock strings for all of the below
    @property
    def description(self) -> ProviderDescription:
        return self._description

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        return self._registry.get_record(ref)

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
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
        return self._registry.lookup(
            self.description.provider_id, identifier, cursor=cursor, limit=limit
        )

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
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
        return self._registry.assets(ref, cursor=cursor, limit=limit)

    def browse(
        self,
        ref: ProviderRecordRef | None = None,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        return self._registry.browse(
            self.description.provider_id, ref, cursor=cursor, limit=limit
        )

    def open_asset(
        self, ref: ProviderAssetRef
    ) -> AbstractContextManager[ProviderAssetStream]:
        return self._registry.open_asset(ref)
