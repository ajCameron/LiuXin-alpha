"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.database.facade.mixins.interlink_mixin_api import (
    DatabaseInterlinkRowsMixinAPI as _DatabaseInterlinkRowsMixinAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseInterlinkRowsMixinAPI = _DatabaseInterlinkRowsMixinAPI[RowAPI]
else:
    DatabaseInterlinkRowsMixinAPI = _DatabaseInterlinkRowsMixinAPI
