"""Bind SDK cache contracts to the host database and physical row types."""

from __future__ import annotations

from typing import TYPE_CHECKING, TypeVar

from LiuXin_alpha_plugins.api.cache_backends.storage_cache_api import (
    StorageCacheAPI as _SDKStorageCacheAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.base_field_api import (
    FieldBasicInterfaceAPI as _SDKFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.base_field_api import (
    RelationFieldBasicInterfaceAPI as _SDKRelationFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.base_field_api import (
    ScalarFieldBasicInterfaceAPI as _SDKScalarFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.many_many_field_api import (
    ManyToManyFieldAPI as _SDKManyToManyFieldAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.many_one_field_api import (
    ManyToOneFieldAPI as _SDKManyToOneFieldAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_many_field_api import (
    OneToManyFieldAPI as _SDKOneToManyFieldAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_one_field_api import (
    CacheOneOneInSameTableFieldAPI as _SDKCacheOneOneInSameTableFieldAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_one_field_api import (
    CacheOneOneInSameTableFieldUniqueAPI as _SDKCacheOneOneInSameTableFieldUniqueAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_one_field_api import (
    CacheOneOneInTwoTableFieldAPI as _SDKCacheOneOneInTwoTableFieldAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.one_one_field_api import (
    CacheOneOneInTwoTableFieldUniqueAPI as _SDKCacheOneOneInTwoTableFieldUniqueAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
    StorageCacheBaseTableAPI as _SDKStorageCacheBaseTableAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.getter_mixins import (
    StorageCacheGetterMixinAPI as _SDKStorageCacheGetterMixinAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.link_table_base_api import (
    StorageCacheLinkTableBaseAPI as _SDKStorageCacheLinkTableBaseAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.many_many_tables_api import (
    StorageCacheManyManyGetterAPI as _SDKStorageCacheManyManyGetterAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.many_many_tables_api import (
    StorageCacheManyToManyLinkTable as _SDKStorageCacheManyToManyLinkTable,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.many_one_tables_api import (
    StorageCacheManyOneGetterAPI as _SDKStorageCacheManyOneGetterAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.many_one_tables_api import (
    StorageCacheManyToOneLinkTable as _SDKStorageCacheManyToOneLinkTable,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_many_tables_api import (
    StorageCacheOneManyGetterAPI as _SDKStorageCacheOneManyGetterAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_many_tables_api import (
    StorageCacheOneToManyLinkTable as _SDKStorageCacheOneToManyLinkTable,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheItemCalibreUUIDTableAPI as _SDKStorageCacheItemCalibreUUIDTableAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneOneGetterAPI as _SDKStorageCacheOneOneGetterAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneToOneLinkTable as _SDKStorageCacheOneToOneLinkTable,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.link_tables_api.one_one_tables_api import (
    StorageCacheOneToOneLinkTableAPI as _SDKStorageCacheOneToOneLinkTableAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.single_table_api import (
    StorageCacheSingleTableAPI as _SDKStorageCacheSingleTableAPI,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    ManyManyInterLinkTableUpdateResults as _SDKManyManyInterLinkTableUpdateResults,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    ManyOneInterLinkTableUpdateResults as _SDKManyOneInterLinkTableUpdateResults,
)

T = TypeVar("T")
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
    FieldBasicInterfaceAPI = _SDKFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    ManyManyInterLinkTableUpdateResults = _SDKManyManyInterLinkTableUpdateResults[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    ManyOneInterLinkTableUpdateResults = _SDKManyOneInterLinkTableUpdateResults[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    ManyToManyFieldAPI = _SDKManyToManyFieldAPI[T, DatabaseAPI, RowAPI, InterlinkRowAPI]
    ManyToOneFieldAPI = _SDKManyToOneFieldAPI[T, DatabaseAPI, RowAPI, InterlinkRowAPI]
    OneToManyFieldAPI = _SDKOneToManyFieldAPI[T, DatabaseAPI, RowAPI, InterlinkRowAPI]
    RelationFieldBasicInterfaceAPI = _SDKRelationFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    ScalarFieldBasicInterfaceAPI = _SDKScalarFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheAPI = _SDKStorageCacheAPI[DatabaseAPI, RowAPI, InterlinkRowAPI]
    StorageCacheBaseTableAPI = _SDKStorageCacheBaseTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheGetterMixinAPI = _SDKStorageCacheGetterMixinAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheItemCalibreUUIDTableAPI = _SDKStorageCacheItemCalibreUUIDTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheLinkTableBaseAPI = _SDKStorageCacheLinkTableBaseAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheManyManyGetterAPI = _SDKStorageCacheManyManyGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheManyOneGetterAPI = _SDKStorageCacheManyOneGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheManyToManyLinkTable = _SDKStorageCacheManyToManyLinkTable[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheManyToOneLinkTable = _SDKStorageCacheManyToOneLinkTable[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneManyGetterAPI = _SDKStorageCacheOneManyGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneOneGetterAPI = _SDKStorageCacheOneOneGetterAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToManyLinkTable = _SDKStorageCacheOneToManyLinkTable[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToOneLinkTable = _SDKStorageCacheOneToOneLinkTable[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheOneToOneLinkTableAPI = _SDKStorageCacheOneToOneLinkTableAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    StorageCacheSingleTableAPI = _SDKStorageCacheSingleTableAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    CacheOneOneInSameTableFieldAPI = _SDKCacheOneOneInSameTableFieldAPI
    CacheOneOneInSameTableFieldUniqueAPI = _SDKCacheOneOneInSameTableFieldUniqueAPI
    CacheOneOneInTwoTableFieldAPI = _SDKCacheOneOneInTwoTableFieldAPI
    CacheOneOneInTwoTableFieldUniqueAPI = _SDKCacheOneOneInTwoTableFieldUniqueAPI
    FieldBasicInterfaceAPI = _SDKFieldBasicInterfaceAPI
    ManyManyInterLinkTableUpdateResults = _SDKManyManyInterLinkTableUpdateResults
    ManyOneInterLinkTableUpdateResults = _SDKManyOneInterLinkTableUpdateResults
    ManyToManyFieldAPI = _SDKManyToManyFieldAPI
    ManyToOneFieldAPI = _SDKManyToOneFieldAPI
    OneToManyFieldAPI = _SDKOneToManyFieldAPI
    RelationFieldBasicInterfaceAPI = _SDKRelationFieldBasicInterfaceAPI
    ScalarFieldBasicInterfaceAPI = _SDKScalarFieldBasicInterfaceAPI
    StorageCacheAPI = _SDKStorageCacheAPI
    StorageCacheBaseTableAPI = _SDKStorageCacheBaseTableAPI
    StorageCacheGetterMixinAPI = _SDKStorageCacheGetterMixinAPI
    StorageCacheItemCalibreUUIDTableAPI = _SDKStorageCacheItemCalibreUUIDTableAPI
    StorageCacheLinkTableBaseAPI = _SDKStorageCacheLinkTableBaseAPI
    StorageCacheManyManyGetterAPI = _SDKStorageCacheManyManyGetterAPI
    StorageCacheManyOneGetterAPI = _SDKStorageCacheManyOneGetterAPI
    StorageCacheManyToManyLinkTable = _SDKStorageCacheManyToManyLinkTable
    StorageCacheManyToOneLinkTable = _SDKStorageCacheManyToOneLinkTable
    StorageCacheOneManyGetterAPI = _SDKStorageCacheOneManyGetterAPI
    StorageCacheOneOneGetterAPI = _SDKStorageCacheOneOneGetterAPI
    StorageCacheOneToManyLinkTable = _SDKStorageCacheOneToManyLinkTable
    StorageCacheOneToOneLinkTable = _SDKStorageCacheOneToOneLinkTable
    StorageCacheOneToOneLinkTableAPI = _SDKStorageCacheOneToOneLinkTableAPI
    StorageCacheSingleTableAPI = _SDKStorageCacheSingleTableAPI
