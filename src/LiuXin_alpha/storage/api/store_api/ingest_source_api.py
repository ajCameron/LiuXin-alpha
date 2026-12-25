"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import BinaryIO as BinaryIO
from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.models import FileInfo as FileInfo
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestInventoryResume as IngestInventoryResume
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestMetadataAvailability as IngestMetadataAvailability
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestObjectDelivery as IngestObjectDelivery
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestObjectResume as IngestObjectResume
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestReadConsistency as IngestReadConsistency
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestSourceCapabilities as IngestSourceCapabilities
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import IngestSourceStoreAPI as IngestSourceStoreAPI
from LiuXin_alpha_plugins.api.storage.stores.ingest_source_api import PreparedIngestObject as PreparedIngestObject
from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.models import StoreInventoryEntry as StoreInventoryEntry
from enum import StrEnum as StrEnum
import dataclasses as dataclasses
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "IngestInventoryResume",
    "IngestMetadataAvailability",
    "IngestObjectDelivery",
    "IngestObjectResume",
    "IngestReadConsistency",
    "IngestSourceCapabilities",
    "IngestSourceStoreAPI",
    "PreparedIngestObject",
]
