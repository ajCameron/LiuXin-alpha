"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.database.facade.mixins.intralink_mixin_api import (
    DatabaseIntralinkRowsMixinAPI as _DatabaseIntralinkRowsMixinAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseIntralinkRowsMixinAPI = _DatabaseIntralinkRowsMixinAPI[RowAPI]
else:
    DatabaseIntralinkRowsMixinAPI = _DatabaseIntralinkRowsMixinAPI
