"""Compatibility exports; definitions are owned by the plugin SDK."""

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from collections.abc import Callable as Callable
from LiuXin_alpha_plugins.api.storage.placement_hints_api import ExpressionStorageHints as ExpressionStorageHints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import ItemStorageHints as ItemStorageHints
from collections.abc import Iterable as Iterable
from LiuXin_alpha_plugins.api.storage.placement_hints_api import ManifestationStorageHints as ManifestationStorageHints
from collections.abc import Mapping as Mapping
from LiuXin_alpha_plugins.api.storage.placement_hints_api import MutableStorageHintRecord as MutableStorageHintRecord
from pathlib import Path as Path
from typing import Protocol as Protocol
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintMetadataSource as StorageHintMetadataSource
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintProvider as StorageHintProvider
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintRecord as StorageHintRecord
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintScalar as StorageHintScalar
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintSource as StorageHintSource
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StorageHintValue as StorageHintValue
from LiuXin_alpha_plugins.api.storage.placement_hints_api import StoragePlacementHints as StoragePlacementHints
from typing import TypeAlias as TypeAlias
from LiuXin_alpha_plugins.api.storage.placement_hints_api import WorkStorageHints as WorkStorageHints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _derive_expression_storage_hints as _derive_expression_storage_hints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _derive_item_storage_hints as _derive_item_storage_hints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _derive_manifestation_storage_hints as _derive_manifestation_storage_hints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _derive_work_storage_hints as _derive_work_storage_hints
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _display_value as _display_value
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _first_target as _first_target
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _format_candidates_from_links as _format_candidates_from_links
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _has_relation_bundle as _has_relation_bundle
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _item_attachment_roles as _item_attachment_roles
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _item_digital_asset_kinds as _item_digital_asset_kinds
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _item_replica_modes as _item_replica_modes
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _link_display_values as _link_display_values
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _manifestation_types_from_links as _manifestation_types_from_links
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _optional_int as _optional_int
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _optional_str as _optional_str
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _preferred_filename_stem as _preferred_filename_stem
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _preferred_storage_key as _preferred_storage_key
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _primary as _primary
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _primary_agent_values as _primary_agent_values
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _relation_links as _relation_links
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _rowish_to_mapping as _rowish_to_mapping
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _target as _target
from LiuXin_alpha_plugins.api.storage.placement_hints_api import _value_from_mapping as _value_from_mapping
from typing import cast as cast
import dataclasses as dataclasses
from LiuXin_alpha_plugins.api.storage.placement_hints_api import derive_storage_hints as derive_storage_hints
from typing import runtime_checkable as runtime_checkable

__all__ = [
    "ExpressionStorageHints",
    "ItemStorageHints",
    "ManifestationStorageHints",
    "MutableStorageHintRecord",
    "StorageHintMetadataSource",
    "StorageHintProvider",
    "StorageHintRecord",
    "StorageHintScalar",
    "StorageHintSource",
    "StorageHintValue",
    "StoragePlacementHints",
    "WorkStorageHints",
    "derive_storage_hints",
]
