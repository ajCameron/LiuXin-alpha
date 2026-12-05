"""
Decide which of a format's identifiers its Manifestation can hold.

A file's metadata may carry any identifier scheme: calibre writes ``mobi-asin``
into MOBI and AZW3 files and keeps ``amazon``, ``goodreads``, ``google`` and
others in an EPUB's OPF. The catalogue accepts only the Manifestation schemes in
:data:`~LiuXin_alpha.metadata.identifiers.MANIFESTATION_IDENTIFIER_SCHEMES`, and
checks values (an ISBN's checksum, a UUID's form). Anything else would abort the
whole book's transaction, so each identifier is sorted here first: those the
Manifestation can hold are stored, and the rest are reported, never dropped
silently. The dry run flags a book with such identifiers; the apply step lists
them under ``not_stored``.

Amazon's schemes are ASINs. ``mobi-asin``, ``amazon`` and calibre's per-store
``amazon_xx`` forms are stored as ``asin`` when the value is shaped like one:
calibre writes the book's UUID as the MOBI ASIN when it has no real one, and
that is a record identifier, not an ASIN.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass

from LiuXin_alpha.metadata.identifiers import (
    MANIFESTATION_IDENTIFIER_SCHEMES,
    normalise_identifier_pair,
    normalise_identifier_scheme,
)

_ASIN_SCHEME = "asin"
_ASIN_ALIASES = re.compile(r"^(?:mobi_asin|amazon(?:_[a-z]{2,3})?)$")
_ASIN_VALUE = re.compile(r"^[A-Z0-9]{10}$")
# Generic ``isbn`` is accepted: its value decides between ISBN-10 and ISBN-13.
_ACCEPTED = frozenset(
    {*(str(scheme) for scheme in MANIFESTATION_IDENTIFIER_SCHEMES), "isbn"}
)

REASON_SCHEME = "no place on a Manifestation"
REASON_NOT_ASIN = "not an ASIN"
REASON_INVALID = "invalid value"


@dataclass(frozen=True, slots=True)
class SortedIdentifiers:
    """
    A format's identifiers, split into those to store and those to report.

    Example:
        >>> found = sort_identifiers([("mobi-asin", "b00abc1234"), ("goodreads", "1")])
        >>> found.stored, found.not_stored
        ((('asin', 'B00ABC1234'),), ('identifier: goodreads=1 (no place on a Manifestation)',))


    :ivar stored: ``(scheme, value)`` pairs the Manifestation accepts, in input order.
    :ivar not_stored: ``identifier: scheme=value (reason)`` notes for the rest.
    """

    stored: tuple[tuple[str, str], ...] = ()
    not_stored: tuple[str, ...] = ()


def sort_identifiers(pairs: Iterable[tuple[str, str]]) -> SortedIdentifiers:
    """
    Split identifiers into those a Manifestation accepts and notes for the rest.

    Each pair is checked as the catalogue would check it: the scheme must be a
    Manifestation scheme, after mapping Amazon's schemes to ``asin``, and the
    value must pass :func:`normalise_identifier_pair`. A repeat of a stored
    identifier is dropped.

    Example:
        >>> sort_identifiers([("isbn", "978-0-306-40615-7"), ("isbn", "123")]).not_stored
        ('identifier: isbn=123 (invalid value)',)
        >>> sort_identifiers([("mobi-asin", "0b9c1f2e-5d6a-4c3b-9e8f-7a6b5c4d3e2f")]).not_stored
        ('identifier: mobi-asin=0b9c1f2e-5d6a-4c3b-9e8f-7a6b5c4d3e2f (not an ASIN)',)


    :param pairs: ``(scheme, value)`` pairs as a reader returned them.
    :return: The sorted identifiers.
    """
    stored: list[tuple[str, str]] = []
    seen: set[tuple[str, str]] = set()
    notes: list[str] = []
    for raw_scheme, raw_value in pairs:
        scheme_text, value = str(raw_scheme).strip(), str(raw_value).strip()
        try:
            scheme = normalise_identifier_scheme(scheme_text)
        except TypeError, ValueError:
            notes.append(_note(scheme_text, value, REASON_INVALID))
            continue
        if _ASIN_ALIASES.match(scheme) or scheme == _ASIN_SCHEME:
            value = value.upper()
            if not _ASIN_VALUE.match(value):
                notes.append(
                    _note(scheme_text, str(raw_value).strip(), REASON_NOT_ASIN)
                )
                continue
            scheme = _ASIN_SCHEME
        if scheme not in _ACCEPTED:
            notes.append(_note(scheme_text, value, REASON_SCHEME))
            continue
        try:
            checked = normalise_identifier_pair(scheme, value)
        except TypeError, ValueError, AttributeError:
            notes.append(_note(scheme_text, value, REASON_INVALID))
            continue
        key = (checked.identifier_type, checked.normalised_value)
        if key in seen:
            continue
        seen.add(key)
        stored.append((scheme, value))
    return SortedIdentifiers(stored=tuple(stored), not_stored=tuple(notes))


def _note(scheme: str, value: str, reason: str) -> str:
    """
    Describe one identifier that isn't stored, in the apply report's ``kind: detail`` form.

    Example:
        >>> _note("goodreads", "12", REASON_SCHEME)
        'identifier: goodreads=12 (no place on a Manifestation)'


    :param scheme: Scheme as read.
    :param value: Value as read.
    :param reason: Why it isn't stored.
    :return: The note.
    """
    return f"identifier: {scheme}={value} ({reason})"
