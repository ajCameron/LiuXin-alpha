"""Compatibility exports; definitions are owned by the plugin SDK."""

from __future__ import annotations

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false
import typing as _typing
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from enum import StrEnum as StrEnum
from typing import Iterable as Iterable

from LiuXin_alpha_plugins.api.formats.edges import ConversionEdge as ConversionEdge
from LiuXin_alpha_plugins.api.formats.edges import (
    ConversionEdgeKind as ConversionEdgeKind,
)
from LiuXin_alpha_plugins.api.formats.edges import (
    ConversionEdgeRegistry as ConversionEdgeRegistry,
)
from LiuXin_alpha_plugins.api.formats.edges import (
    build_legacy_oeb_edges as build_legacy_oeb_edges,
)
from LiuXin_alpha_plugins.api.formats.edges import direct_edge as direct_edge
from LiuXin_alpha_plugins.api.formats.edges import (
    external_tool_edge as external_tool_edge,
)
from LiuXin_alpha_plugins.api.formats.edges import legacy_oeb_edge as legacy_oeb_edge
from LiuXin_alpha_plugins.api.formats.edges import (
    normalize_format_name as normalize_format_name,
)
from LiuXin_alpha_plugins.api.formats.edges import plugin_name as plugin_name
