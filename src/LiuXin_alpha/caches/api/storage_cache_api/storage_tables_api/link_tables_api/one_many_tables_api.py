"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
import dataclasses as dataclasses
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any
from typing import Optional as Optional
from typing import Sequence as Sequence

from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_many_tables_api import (
    OneManyLink as OneManyLink,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_many_tables_api import (
    StorageCacheOneManyGetterAPI as _SDKStorageCacheOneManyGetterAPI,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.one_many_tables_api import (
    StorageCacheOneToManyLinkTable as _SDKStorageCacheOneToManyLinkTable,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as StorageCacheLinkTableBaseAPI,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheOneManyGetterAPI = _SDKStorageCacheOneManyGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToManyLinkTable = _SDKStorageCacheOneToManyLinkTable[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheOneManyGetterAPI = _SDKStorageCacheOneManyGetterAPI
    StorageCacheOneToManyLinkTable = _SDKStorageCacheOneToManyLinkTable
