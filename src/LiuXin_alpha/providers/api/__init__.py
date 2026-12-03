"""
Version one of the public, source-neutral Provider contract.

External Provider packages import from here. The contract depends on no other
LiuXin package, so a Provider can be built and tested on its own.

Example:
    >>> from LiuXin_alpha.providers.api import API_VERSION, ProviderRecordRef
    >>> API_VERSION, ProviderRecordRef("openlibrary", "work", "OL45883W").kind
    (1, 'work')
"""

from LiuXin_alpha.providers.api.errors import (
    ProviderAssetNotFound,
    ProviderContractError,
    ProviderCursorError,
    ProviderError,
    ProviderNotFound,
    ProviderRecordNotFound,
    ProviderUnavailable,
    ProviderUnsupported,
)
from LiuXin_alpha.providers.api.models import (
    API_VERSION,
    MAX_PAGE_SIZE,
    ClaimValue,
    ExternalAssetDescriptor,
    ExternalDigest,
    ExternalIdentifier,
    ExternalLocation,
    MetadataClaim,
    Operation,
    PageStatus,
    PartialDate,
    ProviderAssetRef,
    ProviderCapabilities,
    ProviderCursor,
    ProviderDescription,
    ProviderPage,
    ProviderRecordRef,
    RecordRelation,
    SourceRecord,
)
from LiuXin_alpha.providers.api.provider_api import (
    BaseProvider,
    ProviderAPI,
    ProviderBrowseAPI,
)
from LiuXin_alpha.providers.api.streams import (
    AssetProviderAPI,
    ProviderAssetStream,
    ProviderByteReader,
)

__all__ = [
    "API_VERSION",
    "AssetProviderAPI",
    "ProviderAssetNotFound",
    "ProviderAssetStream",
    "ProviderByteReader",
    "MAX_PAGE_SIZE",
    "BaseProvider",
    "ClaimValue",
    "ExternalAssetDescriptor",
    "ExternalDigest",
    "ExternalIdentifier",
    "ExternalLocation",
    "MetadataClaim",
    "Operation",
    "PageStatus",
    "PartialDate",
    "ProviderAPI",
    "ProviderBrowseAPI",
    "ProviderAssetRef",
    "ProviderCapabilities",
    "ProviderContractError",
    "ProviderCursor",
    "ProviderCursorError",
    "ProviderDescription",
    "ProviderError",
    "ProviderNotFound",
    "ProviderPage",
    "ProviderRecordNotFound",
    "ProviderRecordRef",
    "ProviderUnavailable",
    "ProviderUnsupported",
    "RecordRelation",
    "SourceRecord",
]
