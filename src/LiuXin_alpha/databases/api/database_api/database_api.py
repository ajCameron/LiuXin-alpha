"""Compatibility exports for the SDK database-facade authoring contracts."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.api.database.facade.database_api import (
    DatabaseAPI as _DatabaseAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.driver_wrapper_api.driver_wrapper_api import (
        DatabaseDriverWrapperAPI,
    )
    from LiuXin_alpha.databases.maintenance import Maintainer
    from LiuXin_alpha.databases.api.metadata_sql_api import MetadataSQLAPI
    from LiuXin_alpha.databases.api.row_api import RowAPI

    DatabaseAPI = _DatabaseAPI[
        RowAPI,
        DatabaseDriverWrapperAPI,
        MetadataSQLAPI,
        Any,  # Optional storage is composed above the database layer.
        Maintainer,
        Any,
    ]
else:
    DatabaseAPI = _DatabaseAPI
