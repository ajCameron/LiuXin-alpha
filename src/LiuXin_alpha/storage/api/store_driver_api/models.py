"""Compatibility exports; definitions are owned by the plugin SDK."""

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverCapabilities as DriverCapabilities
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverConcurrencyCapabilities as DriverConcurrencyCapabilities
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverInventoryEntry as DriverInventoryEntry
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverInventoryPage as DriverInventoryPage
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddress as DriverObjectAddress
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressCheckerAPI as DriverObjectAddressCheckerAPI
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressInput as DriverObjectAddressInput
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectAddressT as DriverObjectAddressT
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectHints as DriverObjectHints
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverObjectInfo as DriverObjectInfo
from LiuXin_alpha_plugins.api.storage.drivers.models import DriverStatus as DriverStatus
from LiuXin_alpha_plugins.api.storage.models import EnumerationCompleteness as EnumerationCompleteness
from typing import Generic as Generic
from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.drivers.models import ScopedDriverObjectAddressChecker as ScopedDriverObjectAddressChecker
from LiuXin_alpha_plugins.api.storage.errors import StorageInvalidAddress as StorageInvalidAddress
from typing import TypeAlias as TypeAlias
from typing import TypeVar as TypeVar
from uuid import UUID as UUID
from LiuXin_alpha_plugins.api.storage.drivers.models import _require_aware_datetime as _require_aware_datetime
import dataclasses as dataclasses
from datetime import datetime as datetime
from LiuXin_alpha_plugins.storage.validation import require_unique_metadata as require_unique_metadata
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "DriverCapabilities",
    "DriverConcurrencyCapabilities",
    "DriverObjectInfo",
    "DriverObjectAddress",
    "DriverObjectAddressCheckerAPI",
    "DriverObjectAddressInput",
    "DriverObjectAddressT",
    "DriverInventoryEntry",
    "DriverObjectHints",
    "DriverStatus",
    "ScopedDriverObjectAddressChecker",
]
