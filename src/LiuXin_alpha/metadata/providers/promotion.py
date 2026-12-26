"""
Propose the Work and Expression a Provider record describes, without a catalogue.

A record is a list of source claims. Promotion keeps the few that a new Work
and its first Expression can hold: one title, the authors in order, candidate
language codes and one description. Everything else the record says, including
its identifiers and relations, is listed as not stored, so a reviewer sees what
the source said that the catalogue will not keep.

Nothing here matches names or writes; the caller resolves the proposal against
a catalogue. Source text is kept as the source gave it: a value is trimmed only
to decide whether it is blank, and blank values are ignored.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from LiuXin_alpha_plugins.providers.api import ClaimValue, PartialDate, SourceRecord

from LiuXin_alpha.metadata.identifiers import (
    WORK_IDENTIFIER_SCHEMES,
    normalise_identifier_pair,
)

# Claim fields a Work or Expression holds. Anything else is not stored.
_USED_FIELDS = frozenset({"title", "author", "language", "description"})
_DETAIL_LIMIT = 120
_WORK_SCHEMES = frozenset(scheme.value for scheme in WORK_IDENTIFIER_SCHEMES)


class PromotionError(ValueError):
    """
    Report a record that cannot become a Work.

    Example:
        >>> str(PromotionError("no title"))
        'no title'
    """


@dataclass(frozen=True, slots=True)
class WorkProposal:
    """
    Describe the Work and Expression one record would become.

    Example:
        >>> WorkProposal("Frankenstein", authors=("Mary Shelley",)).to_dict()["authors"]
        ['Mary Shelley']


    :ivar title: The Work's title: the record's first non-blank title.
    :ivar authors: Author names in record order, without repeats.
    :ivar languages: Language codes in record order; the caller uses the first it knows.
    :ivar description: The record's first non-blank description, kept as the Work's comments.
    :ivar match_identifiers: Valid ``(scheme, value)`` pairs of schemes a Work can
        carry, such as ISBNs and DOIs, offered to duplicate matching only; none are stored.
    :ivar not_stored: ``field: detail`` strings for everything else the record says.
    """

    title: str
    authors: tuple[str, ...] = ()
    languages: tuple[str, ...] = ()
    description: str | None = None
    match_identifiers: tuple[tuple[str, str], ...] = ()
    not_stored: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """
        Project the proposal for a JSON result.

        Example:
            >>> WorkProposal("T").to_dict()["description"] is None
            True


        :return: Every field, with tuples as lists.
        """
        return {
            "title": self.title,
            "authors": list(self.authors),
            "languages": list(self.languages),
            "description": self.description,
            "match_identifiers": [list(pair) for pair in self.match_identifiers],
            "not_stored": list(self.not_stored),
        }


def propose_work(record: SourceRecord) -> WorkProposal:
    """
    Choose what a new Work and Expression keep from one record.

    Example:
        >>> from LiuXin_alpha_plugins.providers.api import MetadataClaim, ProviderRecordRef
        >>> record = SourceRecord(
        ...     ProviderRecordRef("gutenberg", "ebook", "84"),
        ...     claims=[
        ...         MetadataClaim("title", "Frankenstein"),
        ...         MetadataClaim("author", "Shelley, Mary"),
        ...         MetadataClaim("subject", "Horror tales"),
        ...     ],
        ... )
        >>> proposal = propose_work(record)
        >>> proposal.title, proposal.authors, proposal.not_stored
        ('Frankenstein', ('Shelley, Mary',), ('subject: Horror tales',))


    :param record: A record as the source returned it.
    :return: The proposal.
    :raises PromotionError: If the record has no non-blank text title.
    """
    chosen: dict[str, list[str]] = {field: [] for field in _USED_FIELDS}
    not_stored: list[str] = []
    for claim in record.claims:
        value = claim.value
        if isinstance(value, str) and not value.strip():
            continue
        if claim.field in _USED_FIELDS and isinstance(value, str):
            chosen[claim.field].append(value)
        else:
            not_stored.append(_detail(claim.field, value))
    if not chosen["title"]:
        raise PromotionError("The record has no title, so it cannot become a Work.")
    title, *other_titles = chosen["title"]
    descriptions = chosen["description"]
    not_stored.extend(_detail("title", value) for value in other_titles)
    not_stored.extend(_detail("description", value) for value in descriptions[1:])
    match_identifiers: list[tuple[str, str]] = []
    for identifier in record.identifiers:
        not_stored.append(f"identifier: {identifier.namespace} {identifier.value}")
        if _matchable(identifier.namespace, identifier.value):
            match_identifiers.append((identifier.namespace, identifier.value))
    for relation in record.relations:
        target = relation.target
        not_stored.append(
            f"relation: {relation.predicate} "
            f"{target.provider_id}/{target.kind}/{target.external_id}"
        )
    return WorkProposal(
        title=title,
        authors=_unique(chosen["author"]),
        languages=_unique(chosen["language"]),
        description=descriptions[0] if descriptions else None,
        match_identifiers=tuple(match_identifiers),
        not_stored=tuple(not_stored),
    )


def _matchable(namespace: str, value: str) -> bool:
    """
    Say whether an identifier is a valid one of a scheme Works carry.

    Example:
        >>> _matchable("isbn", "9780306406157"), _matchable("isbn", "123"), _matchable("gutenberg", "84")
        (True, False, False)


    :param namespace: The source's namespace.
    :param value: The identifier.
    :return: True when the Work matcher can use it.
    """
    try:
        normalised = normalise_identifier_pair(namespace, value)
    except TypeError, ValueError:
        return False
    return normalised.identifier_type in _WORK_SCHEMES


def _unique(values: list[str]) -> tuple[str, ...]:
    """
    Drop later repeats, compared without case or surrounding space.

    Example:
        >>> _unique(["en", "EN ", "fr"])
        ('en', 'fr')


    :param values: Values in record order.
    :return: First spellings, in order.
    """
    seen: set[str] = set()
    kept: list[str] = []
    for value in values:
        key = value.strip().casefold()
        if key not in seen:
            seen.add(key)
            kept.append(value)
    return tuple(kept)


def _detail(field: str, value: ClaimValue) -> str:
    """
    Describe one unused claim in a line, shortening long text.

    Example:
        >>> _detail("publication-date", PartialDate(1818, 1))
        'publication-date: 1818-01'
        >>> len(_detail("description", "x" * 500))
        133


    :param field: The claim's field.
    :param value: The claim's value.
    :return: ``field: detail``.
    """
    if isinstance(value, PartialDate):
        text = "-".join(
            f"{part:02d}" if index else str(part)
            for index, part in enumerate((value.year, value.month, value.day))
            if part is not None
        )
    else:
        text = " ".join(str(value).split())
    if len(text) > _DETAIL_LIMIT:
        text = text[: _DETAIL_LIMIT - 1] + "…"
    return f"{field}: {text}"
