"""Compatibility exports; definitions are owned by the plugin SDK."""

from __future__ import annotations

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from abc import ABC as ABC
from typing import ClassVar as ClassVar
from collections.abc import Mapping as Mapping
from LiuXin_alpha_plugins.api.formats.base import PROVIDER_ID_PATTERN as PROVIDER_ID_PATTERN
from pathlib import Path as Path
from LiuXin_alpha_plugins.api.formats.base import Provider as Provider
from LiuXin_alpha_plugins.api.formats.base import ProviderAvailability as ProviderAvailability
from LiuXin_alpha_plugins.api.formats.base import ProviderContext as ProviderContext
from LiuXin_alpha_plugins.api.formats.base import ProviderDefinitionError as ProviderDefinitionError
from typing import Self as Self
from typing import TYPE_CHECKING as TYPE_CHECKING
from LiuXin_alpha_plugins.api.formats.base import _UNSET as _UNSET
from typing import cast as cast
from dataclasses import dataclass as dataclass
from LiuXin_alpha_plugins.api.formats.base import declared as declared
from LiuXin_alpha_plugins.api.formats.base import declared_formats as declared_formats
from LiuXin_alpha_plugins.api.formats.base import declared_text as declared_text
import inspect as inspect
from LiuXin_alpha_plugins.api.formats.base import is_format_name as is_format_name
import logging as logging
from LiuXin_alpha_plugins.api.formats.edges import normalize_format_name as normalize_format_name
from LiuXin_alpha_plugins.api.formats.base import provider_id_from_name as provider_id_from_name
import re as re
from LiuXin_alpha_plugins.api.formats.base import validate_provider_class as validate_provider_class
