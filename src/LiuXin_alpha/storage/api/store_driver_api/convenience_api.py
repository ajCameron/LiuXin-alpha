"""Compatibility exports; definitions are owned by the plugin SDK."""

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from typing import BinaryIO as BinaryIO
from LiuXin_alpha_plugins.api.storage.drivers.optional_api import DeletableStorageDriverAPI as DeletableStorageDriverAPI
from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import DriverFileIdentifier as DriverFileIdentifier
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import DriverNativeMetadata as DriverNativeMetadata
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddress as DriverObjectAddress
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressInput as DriverObjectAddressInput
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressT as DriverObjectAddressT
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectHints as DriverObjectHints
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectInfo as DriverObjectInfo
from typing import Generic as Generic
from collections.abc import Iterable as Iterable
from collections.abc import Mapping as Mapping
from LiuXin_alpha_plugins.api.storage.drivers.optional_api import ObjectAddressAllocatorStorageDriverAPI as ObjectAddressAllocatorStorageDriverAPI
from pathlib import Path as Path
from LiuXin_alpha_plugins.api.storage.drivers.readable_api import ReadableStorageDriverAPI as ReadableStorageDriverAPI
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import StorageDriverConvenienceAPI as StorageDriverConvenienceAPI
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import StorageDriverConvenienceBase as StorageDriverConvenienceBase
from LiuXin_alpha_plugins.api.storage.drivers.object_address_api import StorageDriverObjectAddressAPI as StorageDriverObjectAddressAPI
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import StorageDriverSource as StorageDriverSource
from LiuXin_alpha_plugins.api.storage.errors import StorageIntegrityError as StorageIntegrityError
from LiuXin_alpha_plugins.api.storage.errors import StorageUnsupportedOperation as StorageUnsupportedOperation
from typing import TypeAlias as TypeAlias
from typing import TypeVar as TypeVar
from LiuXin_alpha_plugins.api.storage.models import WriteMode as WriteMode
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _DriverFileAddressT as _DriverFileAddressT
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _driver_file_address as _driver_file_address
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _driver_object_address as _driver_object_address
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _native_metadata as _native_metadata
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _write_mode as _write_mode
from LiuXin_alpha_plugins.api.storage.drivers.convenience_api import _write_mode_argument as _write_mode_argument
from LiuXin_alpha_plugins.storage.streams import bytes_stream as bytes_stream
from typing import cast as cast
import os as os

__all__ = [
    "DriverFileIdentifier",
    "DriverNativeMetadata",
    "StorageDriverConvenienceBase",
    "StorageDriverConvenienceAPI",
    "StorageDriverSource",
]
