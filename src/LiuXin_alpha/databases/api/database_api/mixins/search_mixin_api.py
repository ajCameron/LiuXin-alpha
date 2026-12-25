"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.database.facade.mixins.search_mixin_api import (
    DatabaseSearchMixinAPI as _DatabaseSearchMixinAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseSearchMixinAPI = _DatabaseSearchMixinAPI[RowAPI]
else:
    DatabaseSearchMixinAPI = _DatabaseSearchMixinAPI
