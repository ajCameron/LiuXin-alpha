"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import Any as Any
from LiuXin_alpha_plugins.api.database.macro_types import CanonicalIdentity as CanonicalIdentity
from LiuXin_alpha_plugins.api.database.macro_types import LINK_TYPE_UNSET as LINK_TYPE_UNSET
from LiuXin_alpha_plugins.api.database.macro_types import LegacyLinkData as LegacyLinkData
from LiuXin_alpha_plugins.api.database.macro_types import LinkRow as LinkRow
from LiuXin_alpha_plugins.api.database.macro_types import LinkValue as LinkValue
from LiuXin_alpha_plugins.api.database.macro_types import LinkedTableRow as LinkedTableRow
from collections.abc import Mapping as Mapping
from LiuXin_alpha_plugins.api.database.macro_types import NormalizedIdentityCollision as NormalizedIdentityCollision
from LiuXin_alpha_plugins.api.database.macro_types import NormalizedIdentityMigrationReport as NormalizedIdentityMigrationReport
from LiuXin_alpha_plugins.api.database.schema import StorageLinkSpec as StorageLinkSpec
from LiuXin_alpha_plugins.api.database.macro_types import UnreferencedRowsSpec as UnreferencedRowsSpec
from LiuXin_alpha_plugins.api.database.macro_types import UnsetLinkType as UnsetLinkType
from dataclasses import dataclass as dataclass
from collections import defaultdict as defaultdict
from dataclasses import field as field

__all__ = [
    "LINK_TYPE_UNSET",
    "CanonicalIdentity",
    "LinkedTableRow",
    "LinkRow",
    "LinkValue",
    "NormalizedIdentityCollision",
    "NormalizedIdentityMigrationReport",
    "UnreferencedRowsSpec",
    "UnsetLinkType",
]
