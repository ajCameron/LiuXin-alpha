
# Todo: Rename provider_api

"""
Synchronous source operations with bounded pages and explicit capabilities.
"""

from typing import Protocol, runtime_checkable

# Todo: Kill all relative importd
from .errors import ProviderUnsupported
from .models import (
    ExternalAssetDescriptor,
    ExternalIdentifier,
    ProviderCursor,
    ProviderDescription,
    ProviderPage,
    ProviderRecordRef,
    SourceRecord,
)


@runtime_checkable
class ProviderAPI(Protocol):
    """Read foreign records without canonical writes or implicit file acquisition.

    Description access must be passive. Implementations own connection cleanup,
    timeouts, snapshot validation and error translation. Calls can perform source
    I/O, so a host must authorize them separately from local catalogue reads.
    Instances are borrowed by Core; their configuring plugin owns their lifetime.
    Explicit source byte access is the separate optional AssetProviderAPI.
    """

    @property
    def description(self) -> ProviderDescription:
        """
        Return stable instance identity and implemented operation capabilities.
        """
        ...

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Retrieve exactly this source entity, or raise ProviderRecordNotFound.
        """
        ...

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Find records by identifier using explicitly documented source matching.
        """
        ...

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Search with source-defined semantics and explicit completeness.
        """
        ...

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Traverse source records within a snapshot, preserving identity.
        """
        ...

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """
        Advertise assets for one record; never download or verify their bytes.
        """
        ...


@runtime_checkable
class ProviderBrowseAPI(Protocol):
    """
    Optional hierarchical navigation; a missing reference selects the root.
    """

    def browse(
        self,
        ref: ProviderRecordRef | None = None,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Return bounded child records without recursively crawling a source.
        """
        ...


class BaseProvider:
    """
    Supply explicit unsupported defaults; override description and get_record.

    This convenience class is optional. Structural implementations can implement
    ProviderAPI directly. Advertise only the optional methods actually supported.
    """

    @property
    def description(self) -> ProviderDescription:
        """
        Return the configured description supplied by the concrete adapter.
        """
        raise NotImplementedError

    def get_record(self, ref: ProviderRecordRef) -> SourceRecord:
        """
        Retrieve one record in the concrete adapter.
        """
        raise NotImplementedError

    def lookup(
        self,
        identifier: ExternalIdentifier,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[SourceRecord]:
        """
        Reject identifier lookup unless the adapter implements and advertises it.
        """
        raise ProviderUnsupported("Identifier lookup is not supported.")

    def search(
        self, query: str, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Reject search unless the adapter implements and advertises it.
        """
        raise ProviderUnsupported("Search is not supported.")

    def enumerate_records(
        self, *, cursor: ProviderCursor | None = None, limit: int = 100
    ) -> ProviderPage[SourceRecord]:
        """
        Reject enumeration unless the adapter implements and advertises it.
        """
        raise ProviderUnsupported("Enumeration is not supported.")

    def assets(
        self,
        ref: ProviderRecordRef,
        *,
        cursor: ProviderCursor | None = None,
        limit: int = 100,
    ) -> ProviderPage[ExternalAssetDescriptor]:
        """
        Reject asset browsing unless the adapter implements and advertises it.
        """
        raise ProviderUnsupported("Asset advertisements are not supported.")
