"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

import dataclasses as dataclasses
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Generic as Generic
from typing import Optional as Optional
from typing import Sequence as Sequence
from typing import TypeVar as TypeVar

from LiuXin_alpha_plugins.api.cache_backends.updates.field_updates import (
    ManyManyInTwoTableFieldUpdate as ManyManyInTwoTableFieldUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.field_updates import (
    ManyOneInTwoTableFieldUpdate as ManyOneInTwoTableFieldUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.field_updates import (
    OneManyInTwoTableFieldUpdate as OneManyInTwoTableFieldUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.field_updates import (
    OneOneInOneTableFieldUpdate as OneOneInOneTableFieldUpdate,
)
from LiuXin_alpha_plugins.caches.updates.field_updates import T as T

from LiuXin_alpha.databases.db_types.database_types import (
    MainTableColumnName as MainTableColumnName,
)
from LiuXin_alpha.databases.db_types.database_types import MainTableID as MainTableID
from LiuXin_alpha.databases.db_types.database_types import (
    MainTableName as MainTableName,
)
