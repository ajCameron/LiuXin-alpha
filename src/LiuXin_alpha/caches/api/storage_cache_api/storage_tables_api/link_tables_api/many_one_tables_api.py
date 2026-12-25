"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
import dataclasses as dataclasses
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any
from typing import Optional as Optional
from typing import Sequence as Sequence

from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.many_one_tables_api import (
    ManyOneLink as ManyOneLink,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.many_one_tables_api import (
    StorageCacheManyOneGetterAPI as _SDKStorageCacheManyOneGetterAPI,
)
from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.many_one_tables_api import (
    StorageCacheManyToOneLinkTable as _SDKStorageCacheManyToOneLinkTable,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as StorageCacheLinkTableBaseAPI,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheManyOneGetterAPI = _SDKStorageCacheManyOneGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheManyToOneLinkTable = _SDKStorageCacheManyToOneLinkTable[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheManyOneGetterAPI = _SDKStorageCacheManyOneGetterAPI
    StorageCacheManyToOneLinkTable = _SDKStorageCacheManyToOneLinkTable
