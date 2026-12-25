"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from typing import TYPE_CHECKING, TypeVar
from typing import Any as Any
from typing import Optional as Optional
from typing import Sequence as Sequence

from LiuXin_alpha_plugins.caches.storage_tables_api.link_tables_api.getter_mixins import (
    StorageCacheGetterMixinAPI as _SDKStorageCacheGetterMixinAPI,
)

from LiuXin_alpha.databases.api import RowAPI as RowAPI
from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI as InterlinkRowAPI
from LiuXin_alpha.databases.db_types.database_types import DstTableID as DstTableID
from LiuXin_alpha.databases.db_types.database_types import SrcTableID as SrcTableID
from LiuXin_alpha.databases.db_types.database_types import (
    TableColumnName as TableColumnName,
)

T = TypeVar("T")
if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    StorageCacheGetterMixinAPI = _SDKStorageCacheGetterMixinAPI[
        DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    StorageCacheGetterMixinAPI = _SDKStorageCacheGetterMixinAPI
