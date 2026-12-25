"""Compatibility exports; definitions are owned by the plugin SDK."""

from LiuXin_alpha_plugins.api.storage.models import Digest as Digest
from LiuXin_alpha_plugins.api.storage.models import Location as Location
from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StoragePlacementHints as StoragePlacementHints
from LiuXin_alpha_plugins.api.storage.stores.identity_api import StoreConfigurationAPI as StoreConfigurationAPI
from LiuXin_alpha_plugins.api.storage.stores.identity_api import StoreIdentityAPI as StoreIdentityAPI
from LiuXin_alpha_plugins.api.storage.errors import StoreInvalidLocation as StoreInvalidLocation
from LiuXin_alpha_plugins.api.storage.models import StoreUUID as StoreUUID
from LiuXin_alpha_plugins.api.storage.errors import StoreUnsupportedOperation as StoreUnsupportedOperation
import abc as abc
from typing import runtime_checkable as runtime_checkable

__all__ = ["StoreConfigurationAPI", "StoreIdentityAPI"]
