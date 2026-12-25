"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
import dataclasses as dataclasses
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any
from typing import Generic as Generic
from typing import Optional as Optional
from typing import TypeVar as TypeVar
from typing import Union as Union

from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_one_field_api import (
    OneOneInTwoTableFieldUpdate as OneOneInTwoTableFieldUpdate,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.one_one_field_api import (
    CacheOneOneInSameTableFieldAPI as _SDKCacheOneOneInSameTableFieldAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.one_one_field_api import (
    CacheOneOneInSameTableFieldUniqueAPI as _SDKCacheOneOneInSameTableFieldUniqueAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.one_one_field_api import (
    CacheOneOneInTwoTableFieldAPI as _SDKCacheOneOneInTwoTableFieldAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.one_one_field_api import (
    CacheOneOneInTwoTableFieldUniqueAPI as _SDKCacheOneOneInTwoTableFieldUniqueAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.one_one_field_api import T as T

from LiuXin_alpha.caches.api.storage_cache_api.storage_fields_api.base_field_api import (
    RelationFieldBasicInterfaceAPI as RelationFieldBasicInterfaceAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_fields_api.base_field_api import (
    ScalarFieldBasicInterfaceAPI as ScalarFieldBasicInterfaceAPI,
)
from LiuXin_alpha.caches.updates.field_updates import (
    OneOneInOneTableFieldUpdate as OneOneInOneTableFieldUpdate,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    CacheOneOneInSameTableFieldAPI = _SDKCacheOneOneInSameTableFieldAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    CacheOneOneInSameTableFieldUniqueAPI = _SDKCacheOneOneInSameTableFieldUniqueAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    CacheOneOneInTwoTableFieldAPI = _SDKCacheOneOneInTwoTableFieldAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    CacheOneOneInTwoTableFieldUniqueAPI = _SDKCacheOneOneInTwoTableFieldUniqueAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    CacheOneOneInSameTableFieldAPI = _SDKCacheOneOneInSameTableFieldAPI
    CacheOneOneInSameTableFieldUniqueAPI = _SDKCacheOneOneInSameTableFieldUniqueAPI
    CacheOneOneInTwoTableFieldAPI = _SDKCacheOneOneInTwoTableFieldAPI
    CacheOneOneInTwoTableFieldUniqueAPI = _SDKCacheOneOneInTwoTableFieldUniqueAPI
