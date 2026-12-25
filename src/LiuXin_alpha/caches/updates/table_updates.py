"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

import dataclasses as dataclasses
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Any as Any

from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    MainTableUpdate as MainTableUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    MainTableUpdateResults as MainTableUpdateResults,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    ManyManyInterlinkTableUpdate as ManyManyInterlinkTableUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    ManyOneInterlinkTableUpdate as ManyOneInterlinkTableUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    OneManyInterlinkTableUpdate as OneManyInterlinkTableUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    OneManyInterLinkTableUpdateResults as OneManyInterLinkTableUpdateResults,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    OneOneInterLinkTableUpdate as OneOneInterLinkTableUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.updates.table_updates import (
    OneOneInterLinkTableUpdateResults as OneOneInterLinkTableUpdateResults,
)
from LiuXin_alpha_plugins.caches.updates.table_updates import (
    ManyManyInterLinkTableUpdateResults as ManyManyInterLinkTableUpdateResults,
)
from LiuXin_alpha_plugins.caches.updates.table_updates import (
    ManyOneInterLinkTableUpdateResults as ManyOneInterLinkTableUpdateResults,
)
