"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Optional as Optional
from typing import Sequence as Sequence
from typing import TypeVar as TypeVar
from typing import Union as Union

from LiuXin_alpha_plugins.caches.storage_fields_api.many_many_field_api import (
    ManyToManyFieldAPI as _SDKManyToManyFieldAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.many_many_field_api import T as T

from LiuXin_alpha.caches.api.storage_cache_api.storage_fields_api.base_field_api import (
    RelationFieldBasicInterfaceAPI as RelationFieldBasicInterfaceAPI,
)
from LiuXin_alpha.caches.api.storage_cache_api.storage_fields_api.util_mixins import (
    IndividualLinkProperties as IndividualLinkProperties,
)
from LiuXin_alpha.caches.updates.field_updates import (
    ManyManyInTwoTableFieldUpdate as ManyManyInTwoTableFieldUpdate,
)

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    ManyToManyFieldAPI = _SDKManyToManyFieldAPI[T, DatabaseAPI, RowAPI, InterlinkRowAPI]
else:
    ManyToManyFieldAPI = _SDKManyToManyFieldAPI
