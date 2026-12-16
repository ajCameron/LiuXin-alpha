"""Compatibility exports; definitions are owned by the plugin SDK."""

from __future__ import annotations

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false

from LiuXin_alpha_plugins.api.formats.metadata import CalibreFields as CalibreFields
from LiuXin_alpha_plugins.api.formats.metadata import CalibreMetadataReader as CalibreMetadataReader
from LiuXin_alpha_plugins.api.formats.metadata import CalibreMetadataWriter as CalibreMetadataWriter
from typing import ClassVar as ClassVar
from LiuXin_alpha_plugins.api.formats.metadata import CoverExtractor as CoverExtractor
from LiuXin_alpha_plugins.api.formats.metadata import CoverImage as CoverImage
from LiuXin_alpha_plugins.api.formats.metadata import JSONValue as JSONValue
from typing import Literal as Literal
from collections.abc import Mapping as Mapping
from types import MappingProxyType as MappingProxyType
from LiuXin_alpha_plugins.api.formats.metadata import MetadataFieldsError as MetadataFieldsError
from LiuXin_alpha_plugins.api.formats.metadata import MetadataReader as MetadataReader
from LiuXin_alpha_plugins.api.formats.metadata import MetadataWriter as MetadataWriter
from pathlib import Path as Path
from LiuXin_alpha_plugins.api.formats.base import Provider as Provider
from LiuXin_alpha_plugins.api.formats.base import ProviderContext as ProviderContext
from typing import Self as Self
from LiuXin_alpha_plugins.api.formats.metadata import WEMIFields as WEMIFields
from LiuXin_alpha_plugins.api.formats.metadata import WEMILevel as WEMILevel
from LiuXin_alpha_plugins.api.formats.metadata import WEMIMetadataReader as WEMIMetadataReader
from LiuXin_alpha_plugins.api.formats.metadata import WEMIMetadataWriter as WEMIMetadataWriter
from LiuXin_alpha_plugins.api.formats.metadata import WEMI_LEVELS as WEMI_LEVELS
from LiuXin_alpha_plugins.api.formats.metadata import _article as _article
from LiuXin_alpha_plugins.api.formats.metadata import _document as _document
from LiuXin_alpha_plugins.api.formats.metadata import _object_document as _object_document
from abc import abstractmethod as abstractmethod
from typing import cast as cast
from dataclasses import dataclass as dataclass
from LiuXin_alpha_plugins.api.formats.base import declared_formats as declared_formats
from LiuXin_alpha_plugins.api.formats.metadata import frozen_fields as frozen_fields
from LiuXin_alpha_plugins.api.formats.metadata import frozen_json as frozen_json
from LiuXin_alpha_plugins.api.formats.base import is_format_name as is_format_name
import json as json
import math as math
from LiuXin_alpha_plugins.api.formats.metadata import thawed_json as thawed_json
