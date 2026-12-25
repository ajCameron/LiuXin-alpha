"""Compatibility exports for SDK-owned cache authoring contracts and defaults."""

from __future__ import annotations

import dataclasses as dataclasses
from typing import TYPE_CHECKING as TYPE_CHECKING
from typing import Generic as Generic
from typing import Optional as Optional
from typing import TypeVar as TypeVar

from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.util_mixins import (
    IndividualLinkProperties as IndividualLinkProperties,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.util_mixins import (
    LinkDstUpdate as LinkDstUpdate,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.util_mixins import (
    LinkDstUpdateMixin as LinkDstUpdateMixin,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.util_mixins import (
    LinkPropertiesMixin as LinkPropertiesMixin,
)
from LiuXin_alpha_plugins.api.cache_backends.storage_fields_api.util_mixins import (
    SrcDstIDMixin as SrcDstIDMixin,
)
from LiuXin_alpha_plugins.caches.storage_fields_api.util_mixins import T as T
