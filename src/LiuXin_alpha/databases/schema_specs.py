"""Compatibility exports; definitions are owned by the plugin SDK."""

from typing import Any as Any
from enum import Enum as Enum
from LiuXin_alpha_plugins.api.database.schema import LinkCapabilities as LinkCapabilities
from LiuXin_alpha_plugins.api.database.schema import LinkCardinality as LinkCardinality
from LiuXin_alpha_plugins.api.database.schema import LinkKind as LinkKind
from typing import Mapping as Mapping
from typing import Optional as Optional
from LiuXin_alpha_plugins.api.database.schema import PhysicalTableSpec as PhysicalTableSpec
from LiuXin_alpha_plugins.api.database.schema import RelationKind as RelationKind
from LiuXin_alpha_plugins.api.database.schema import StorageColumnSpec as StorageColumnSpec
from LiuXin_alpha_plugins.api.database.schema import StorageForeignKeySpec as StorageForeignKeySpec
from LiuXin_alpha_plugins.api.database.schema import StorageIndexSpec as StorageIndexSpec
from LiuXin_alpha_plugins.api.database.schema import StorageLinkSpec as StorageLinkSpec
from LiuXin_alpha_plugins.api.database.schema import StorageSchemaSpec as StorageSchemaSpec
from LiuXin_alpha_plugins.api.database.schema import StorageTableSpec as StorageTableSpec
from LiuXin_alpha_plugins.databases.schema import (
    build_row_dataclass_for_table as build_row_dataclass_for_table,
)
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from dataclasses import make_dataclass as make_dataclass
