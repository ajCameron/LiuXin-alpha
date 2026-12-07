"""Compatibility exports; definitions are owned by the plugin SDK."""

from __future__ import annotations

# Private forwards preserve historical imports during extraction.
# pyright: reportPrivateUsage=false
import typing as _typing
from dataclasses import dataclass as dataclass
from dataclasses import field as field
from typing import Any as Any
from typing import Iterable as Iterable
from typing import Mapping as Mapping

from LiuXin_alpha_plugins.api.formats.report import (
    ConversionLossEvent as ConversionLossEvent,
)
from LiuXin_alpha_plugins.api.formats.report import (
    ConversionLossSample as ConversionLossSample,
)
from LiuXin_alpha_plugins.api.formats.report import ConversionReport as ConversionReport
from LiuXin_alpha_plugins.api.formats.report import (
    ensure_conversion_report as ensure_conversion_report,
)
