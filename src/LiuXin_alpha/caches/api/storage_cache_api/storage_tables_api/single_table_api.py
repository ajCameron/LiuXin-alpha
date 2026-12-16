"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from collections.abc import Iterable as Iterable
from collections.abc import Sequence as Sequence
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any

from LiuXin_alpha_plugins.caches.storage_tables_api.single_table_api import (
    StorageCacheSingleTableAPI as _SDKStorageCacheSingleTableAPI,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    StorageCacheBaseTableAPI as StorageCacheBaseTableAPI,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheSingleTableAPI = _SDKStorageCacheSingleTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheSingleTableAPI = _SDKStorageCacheSingleTableAPI
