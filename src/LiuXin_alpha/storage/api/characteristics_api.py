"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.characteristics_api import StorageCharacteristics as StorageCharacteristics
from LiuXin_alpha_plugins.api.storage.characteristics_api import StorageLimitation as StorageLimitation
from LiuXin_alpha_plugins.api.storage.characteristics_api import StoragePublicationModel as StoragePublicationModel
from LiuXin_alpha_plugins.api.storage.characteristics_api import StorageTemporarySpaceRequirement as StorageTemporarySpaceRequirement
from LiuXin_alpha_plugins.api.storage.characteristics_api import StorageWriteUsage as StorageWriteUsage
from LiuXin_alpha_plugins.api.storage.characteristics_api import StoreCharacteristicsAPI as StoreCharacteristicsAPI
from enum import StrEnum as StrEnum
import dataclasses as dataclasses
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "StorageCharacteristics",
    "StorageLimitation",
    "StoragePublicationModel",
    "StorageTemporarySpaceRequirement",
    "StorageWriteUsage",
    "StoreCharacteristicsAPI",
]
