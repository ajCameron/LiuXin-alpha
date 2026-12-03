"""
Strict, small JSON boundary helpers shared by service adapters.

Each helper checks one decoded JSON value and raises ProviderUnavailable when
the source sent something else, so a malformed response never reaches records.

Example:
    >>> mapping({"title": "Emma"})["title"], natural("12")
    ('Emma', 12)
"""

import hashlib
import json
import re
from typing import Any, cast

from LiuXin_alpha.providers.api import MetadataClaim, PartialDate, ProviderUnavailable


def mapping(value: Any) -> dict[str, Any]:
    """
    Require a decoded JSON object.

    Example:
        >>> mapping([])
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderUnavailable: Source metadata has an invalid object.


    :param value: Decoded JSON value.
    :return: The value, typed as a dict.
    :raises ProviderUnavailable: If it is not a dict.
    """
    if not isinstance(value, dict):
        raise ProviderUnavailable("Source metadata has an invalid object.")
    return cast(dict[str, Any], value)


def sequence(value: Any) -> list[Any]:
    """
    Require a decoded JSON array.

    Example:
        >>> sequence([1, 2])
        [1, 2]


    :param value: Decoded JSON value.
    :return: The value, typed as a list.
    :raises ProviderUnavailable: If it is not a list.
    """
    if not isinstance(value, list):
        raise ProviderUnavailable("Source metadata has an invalid collection.")
    return cast(list[Any], value)  # type: ignore[redundant-cast]


def string(value: Any) -> str:
    """
    Require nonempty JSON text without NUL; the text is not stripped.

    Example:
        >>> string("Emma")
        'Emma'
        >>> string("")
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderUnavailable: Source metadata has an invalid string.


    :param value: Decoded JSON value.
    :return: The text, unchanged.
    :raises ProviderUnavailable: If it is not a nonempty string without NUL.
    """
    if not isinstance(value, str) or not value or "\x00" in value:
        raise ProviderUnavailable("Source metadata has an invalid string.")
    return value


def natural(value: Any) -> int:
    """
    Require a nonnegative integer, accepting ASCII decimal text for sources that quote counts.

    Booleans and floats are rejected.

    Example:
        >>> natural(3), natural("42")
        (3, 42)
        >>> natural(True)
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderUnavailable: Source metadata has an invalid count.


    :param value: Decoded JSON value.
    :return: The integer.
    :raises ProviderUnavailable: If it is not a nonnegative int or decimal text.
    """
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < 0:
        raise ProviderUnavailable("Source metadata has an invalid count.")
    return value


def revision(value: Any) -> str:
    """
    Fingerprint a source document as a revision, independent of key order.

    The fingerprint is a source assertion for change detection, not a verified
    version.

    Example:
        >>> revision({"a": 1, "b": 2}) == revision({"b": 2, "a": 1})
        True


    :param value: JSON-serializable source document.
    :return: Hex SHA-256 of its sorted-key JSON encoding.
    :raises TypeError: If the value is not JSON-serializable.
    """
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode()
    ).hexdigest()


def date_claim(field: str, value: str) -> MetadataClaim:
    """
    Recognize exact ISO calendar precision; retain everything else as text.

    ``YYYY``, ``YYYY-MM`` and ``YYYY-MM-DD`` become a PartialDate with that
    precision when the date exists. Anything else, including impossible dates,
    stays a text claim.

    Example:
        >>> date_claim("published", "1813-01").value
        PartialDate(year=1813, month=1, day=None)
        >>> date_claim("published", "c. 1813").value
        'c. 1813'


    :param field: Claim field token, such as ``published``.
    :param value: Date text from the source.
    :return: A date claim with a PartialDate or the original text.
    :raises ValueError: If the field is not a vocabulary token or the text contains NUL.
    """
    if re.fullmatch(r"\d{4}(?:-\d{2}(?:-\d{2})?)?", value):
        try:
            return MetadataClaim(field, PartialDate(*map(int, value.split("-"))))
        except ValueError:
            pass
    return MetadataClaim(field, value)
