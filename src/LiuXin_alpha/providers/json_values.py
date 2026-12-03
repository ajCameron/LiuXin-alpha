"""
Strict, small JSON boundary helpers shared by service adapters.
"""

import hashlib
import json
import re
from typing import Any, cast

from .api import MetadataClaim, PartialDate, ProviderUnavailable


def mapping(value: Any) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ProviderUnavailable("Source metadata has an invalid object.")
    return cast(dict[str, Any], value)


def sequence(value: Any) -> list[Any]:
    if not isinstance(value, list):
        raise ProviderUnavailable("Source metadata has an invalid collection.")
    return cast(list[Any], value)  # type: ignore[redundant-cast]


def string(value: Any) -> str:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ProviderUnavailable("Source metadata has an invalid string.")
    return value


def natural(value: Any) -> int:
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < 0:
        raise ProviderUnavailable("Source metadata has an invalid count.")
    return value


def revision(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def date_claim(field: str, value: str) -> MetadataClaim:
    """Recognize exact ISO calendar precision; retain everything else as text."""
    if re.fullmatch(r"\d{4}(?:-\d{2}(?:-\d{2})?)?", value):
        try:
            return MetadataClaim(field, PartialDate(*map(int, value.split("-"))))
        except ValueError:
            pass
    return MetadataClaim(field, value)
