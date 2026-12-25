"""Compatibility exports; definitions are owned by the plugin SDK."""

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddress as DriverObjectAddress
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressT as DriverObjectAddressT
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectInfo as DriverObjectInfo
from LiuXin_alpha_plugins.api.storage.drivers.accelerators_api import NativeCopyStorageDriverAPI as NativeCopyStorageDriverAPI
from LiuXin_alpha_plugins.api.storage.drivers.accelerators_api import NativeDigestStorageDriverAPI as NativeDigestStorageDriverAPI
from LiuXin_alpha_plugins.api.storage.drivers.accelerators_api import NativeMoveStorageDriverAPI as NativeMoveStorageDriverAPI
from typing import Protocol as Protocol
from typing import TypeVar as TypeVar
from LiuXin_alpha_plugins.api.storage.models import WriteMode as WriteMode
from LiuXin_alpha_plugins.api.storage.drivers.accelerators_api import _DriverObjectAddressContraT as _DriverObjectAddressContraT
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "NativeCopyStorageDriverAPI",
    "NativeDigestStorageDriverAPI",
    "NativeMoveStorageDriverAPI",
]
