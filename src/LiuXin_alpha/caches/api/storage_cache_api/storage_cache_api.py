"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
import inspect as inspect
from collections.abc import Callable as Callable
from dataclasses import dataclass as dataclass
from types import MappingProxyType as MappingProxyType
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any
from typing import ClassVar as ClassVar
from typing import Iterable as Iterable
from typing import Mapping as Mapping
from typing import Optional as Optional
from typing import Sequence as Sequence
from typing import Union as Union
from typing import cast as cast

from LiuXin_alpha_plugins.api.cache_backends.storage_cache_api import (
    StorageCacheCapabilities as StorageCacheCapabilities,
)
from LiuXin_alpha_plugins.caches.storage_cache_api import FieldKey as FieldKey
from LiuXin_alpha_plugins.caches.storage_cache_api import LinkTableKey as LinkTableKey
from LiuXin_alpha_plugins.caches.storage_cache_api import (
    StorageCacheAPI as _SDKStorageCacheAPI,
)

from LiuXin_alpha.caches.api.storage_cache_api.storage_fields_api.base_field_api import (
    FieldBasicInterfaceAPI as FieldBasicInterfaceAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    StorageCacheBaseTableAPI as StorageCacheBaseTableAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.base_table_api import (
    TableTypes as TableTypes,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as StorageCacheLinkTableBaseAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.many_many_tables_api import (
    StorageCacheManyToManyLinkTable as StorageCacheManyToManyLinkTable,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.many_one_tables_api import (
    StorageCacheManyToOneLinkTable as StorageCacheManyToOneLinkTable,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.one_many_tables_api import (
    StorageCacheOneToManyLinkTable as StorageCacheOneToManyLinkTable,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneToOneLinkTable as StorageCacheOneToOneLinkTable,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_tables_api.single_table_api import (
    StorageCacheSingleTableAPI as StorageCacheSingleTableAPI,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheAPI = _SDKStorageCacheAPI[DatabaseAPI, RowAPI, InterlinkRowAPI]
else:
    StorageCacheAPI = _SDKStorageCacheAPI
