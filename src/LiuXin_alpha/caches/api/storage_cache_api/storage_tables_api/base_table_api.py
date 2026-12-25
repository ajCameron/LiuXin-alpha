"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from dataclasses import dataclass as dataclass
from enum import Enum as Enum
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING

from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    MANY_MANY as MANY_MANY,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    MANY_ONE as MANY_ONE,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    ONE_MANY as ONE_MANY,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    ONE_ONE as ONE_ONE,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    TableMetadata as TableMetadata,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    TableTypes as TableTypes,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    null as null,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.base_table_api import (
    StorageCacheBaseTableAPI as _SDKStorageCacheBaseTableAPI,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheBaseTableAPI = _SDKStorageCacheBaseTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheBaseTableAPI = _SDKStorageCacheBaseTableAPI
