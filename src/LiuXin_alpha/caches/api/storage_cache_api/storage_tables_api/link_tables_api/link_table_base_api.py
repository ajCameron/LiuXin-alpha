"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Generic as Generic
from typing import TypeVar as TypeVar

from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as _SDKStorageCacheLinkTableBaseAPI,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.link_table_base_api import (
    T as T,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    StorageCacheBaseTableAPI as StorageCacheBaseTableAPI,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheLinkTableBaseAPI = _SDKStorageCacheLinkTableBaseAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheLinkTableBaseAPI = _SDKStorageCacheLinkTableBaseAPI
