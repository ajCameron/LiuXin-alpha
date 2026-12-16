"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.database.facade.mixins.linked_rows_mixin_api import (
    DatabaseLinkedRowsMixinAPI as _DatabaseLinkedRowsMixinAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseLinkedRowsMixinAPI = _DatabaseLinkedRowsMixinAPI[RowAPI]
else:
    DatabaseLinkedRowsMixinAPI = _DatabaseLinkedRowsMixinAPI
