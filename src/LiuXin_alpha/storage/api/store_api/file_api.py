"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import BinaryIO as BinaryIO
from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.stores.file_api import DigestingStoreAPI as DigestingStoreAPI
from LiuXin_alpha_plugins.api.storage.models import FileInfo as FileInfo
from collections.abc import Iterator as Iterator
from LiuXin_alpha_plugins.api.storage.models import Location as Location
from LiuXin_alpha_plugins.api.storage.stores.file_api import NativeCopyStoreAPI as NativeCopyStoreAPI
from LiuXin_alpha_plugins.api.storage.stores.file_api import NativeImportStoreAPI as NativeImportStoreAPI
from LiuXin_alpha_plugins.api.storage.stores.file_api import NativeMoveStoreAPI as NativeMoveStoreAPI
from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StoragePlacementHints as StoragePlacementHints
from LiuXin_alpha_plugins.api.storage.models import StoreCapabilities as StoreCapabilities
from LiuXin_alpha_plugins.api.storage.stores.file_api import StoreCoreAPI as StoreCoreAPI
from LiuXin_alpha_plugins.api.storage.errors import StoreError as StoreError
from LiuXin_alpha_plugins.api.storage.stores.file_api import StoreFileAPI as StoreFileAPI
from LiuXin_alpha_plugins.api.storage.stores.file_api import StoreFileBase as StoreFileBase
from LiuXin_alpha_plugins.api.storage.models import StoreInventoryEntry as StoreInventoryEntry
from LiuXin_alpha_plugins.api.storage.models import StoreInventoryPage as StoreInventoryPage
from LiuXin_alpha_plugins.api.storage.errors import StoreNotFound as StoreNotFound
from LiuXin_alpha_plugins.api.storage.models import StoreStatus as StoreStatus
from LiuXin_alpha_plugins.api.storage.errors import StoreUnsupportedOperation as StoreUnsupportedOperation
from types import TracebackType as TracebackType
from LiuXin_alpha_plugins.api.storage.models import WriteMode as WriteMode
from LiuXin_alpha_plugins.api.storage.stores.file_api import WriteSessionAPI as WriteSessionAPI
import abc as abc
import hashlib as hashlib
import io as io
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "DigestingStoreAPI",
    "StoreCoreAPI",
    "NativeImportStoreAPI",
    "NativeCopyStoreAPI",
    "NativeMoveStoreAPI",
    "StoreFileBase",
    "StoreFileAPI",
    "WriteSessionAPI",
]
