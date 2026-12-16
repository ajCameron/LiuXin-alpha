"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
import dataclasses as dataclasses
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any
from typing import Optional as Optional
from typing import Sequence as Sequence

from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_one_tables_api import (
    OneOneLink as OneOneLink,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheItemCalibreUUIDTableAPI as _SDKStorageCacheItemCalibreUUIDTableAPI,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneOneGetterAPI as _SDKStorageCacheOneOneGetterAPI,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneToOneLinkTable as _SDKStorageCacheOneToOneLinkTable,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneToOneLinkTableAPI as _SDKStorageCacheOneToOneLinkTableAPI,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    TableTypes as TableTypes,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as StorageCacheLinkTableBaseAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.link_table_base_api import (
    T as T,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheItemCalibreUUIDTableAPI = _SDKStorageCacheItemCalibreUUIDTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneOneGetterAPI = _SDKStorageCacheOneOneGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToOneLinkTable = _SDKStorageCacheOneToOneLinkTable[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToOneLinkTableAPI = _SDKStorageCacheOneToOneLinkTableAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheItemCalibreUUIDTableAPI = _SDKStorageCacheItemCalibreUUIDTableAPI
    StorageCacheOneOneGetterAPI = _SDKStorageCacheOneOneGetterAPI
    StorageCacheOneToOneLinkTable = _SDKStorageCacheOneToOneLinkTable
    StorageCacheOneToOneLinkTableAPI = _SDKStorageCacheOneToOneLinkTableAPI
