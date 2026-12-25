"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import abc as abc
from collections.abc import Mapping as Mapping
from typing import TYPE_CHECKING, TypeVar
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import ClassVar as ClassVar
from typing import Generic as Generic
from typing import Iterable as Iterable
from typing import Literal as Literal
from typing import Optional as Optional
from typing import TypeVar as TypeVar
from typing import Union as Union

from LiuXin_alpha_plugins.caches.storage_fields_api.base_field_api import (
    FieldBasicInterfaceAPI as _SDKFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.base_field_api import (
    RelationFieldBasicInterfaceAPI as _SDKRelationFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.base_field_api import (
    ScalarFieldBasicInterfaceAPI as _SDKScalarFieldBasicInterfaceAPI,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.base_field_api import T as T

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api import DatabaseAPI, RowAPI
    from LiuXin_alpha.databases.api.row_api import InterlinkRowAPI

    FieldBasicInterfaceAPI = _SDKFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    RelationFieldBasicInterfaceAPI = _SDKRelationFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
    ScalarFieldBasicInterfaceAPI = _SDKScalarFieldBasicInterfaceAPI[
        T, DatabaseAPI, RowAPI, InterlinkRowAPI
    ]
else:
    FieldBasicInterfaceAPI = _SDKFieldBasicInterfaceAPI
    RelationFieldBasicInterfaceAPI = _SDKRelationFieldBasicInterfaceAPI
    ScalarFieldBasicInterfaceAPI = _SDKScalarFieldBasicInterfaceAPI
