"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.database.facade.mixins.tree_mixin_api import (
    DatabaseTreeMixinAPI as _DatabaseTreeMixinAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseTreeMixinAPI = _DatabaseTreeMixinAPI[RowAPI]
else:
    DatabaseTreeMixinAPI = _DatabaseTreeMixinAPI
