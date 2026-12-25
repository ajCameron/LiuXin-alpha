"""Check which claims a promoted Provider record keeps, and how the rest are reported."""

from __future__ import annotations

import pytest
from LiuXin_alpha_plugins.providers.api import (
    ExternalIdentifier,
    MetadataClaim,
    PartialDate,
    ProviderRecordRef,
    RecordRelation,
    SourceRecord,
)

from LiuXin_alpha.metadata.providers.promotion import (
    PromotionError,
    WorkProposal,
    propose_work,
)

REF = ProviderRecordRef("shelf", "ebook", "84")


def _record(*claims: MetadataClaim, **values: object) -> SourceRecord:
    return SourceRecord(REF, claims, **values)  # type: ignore[arg-type]


def test_proposal_keeps_first_title_authors_in_order_and_one_description() -> None:
    proposal = propose_work(
        _record(
            MetadataClaim("title", "  "),
            MetadataClaim("title", "Frankenstein"),
            MetadataClaim("title", "Frankenstein; or, The Modern Prometheus"),
            MetadataClaim("author", "Mary Shelley"),
            MetadataClaim("author", "Percy Shelley"),
            MetadataClaim("author", "mary shelley "),
            MetadataClaim("language", "en"),
            MetadataClaim("language", "EN"),
            MetadataClaim("language", "fr"),
            MetadataClaim("description", "<p>A modern Prometheus.</p>"),
            MetadataClaim("description", "Second blurb"),
        )
    )

    assert proposal.title == "Frankenstein"
    assert proposal.authors == ("Mary Shelley", "Percy Shelley")
    assert proposal.languages == ("en", "fr")
    assert proposal.description == "<p>A modern Prometheus.</p>"
    assert proposal.not_stored == (
        "title: Frankenstein; or, The Modern Prometheus",
        "description: Second blurb",
    )


def test_everything_else_is_reported_not_stored() -> None:
    proposal = propose_work(
        _record(
            MetadataClaim("title", "Frankenstein"),
            MetadataClaim("subject", "Horror tales"),
            MetadataClaim("publication-date", PartialDate(1818, 1)),
            MetadataClaim("page-count", 280),
            MetadataClaim("author", 7),
            identifiers=(
                ExternalIdentifier("gutenberg", "84"),
                ExternalIdentifier("isbn", "9780306406157"),
            ),
            relations=(
                RecordRelation(
                    "author", ProviderRecordRef("openlibrary", "author", "OL25342A")
                ),
            ),
        )
    )

    assert proposal.authors == ()
    assert proposal.not_stored == (
        "subject: Horror tales",
        "publication-date: 1818-01",
        "page-count: 280",
        "author: 7",
        "identifier: gutenberg 84",
        "identifier: isbn 9780306406157",
        "relation: author openlibrary/author/OL25342A",
    )
    # Only schemes the catalogue knows are offered to duplicate matching.
    assert proposal.match_identifiers == (("isbn", "9780306406157"),)


def test_long_values_are_shortened_on_one_line() -> None:
    proposal = propose_work(
        _record(
            MetadataClaim("title", "T"),
            MetadataClaim("rights", "line one\nline two " + "x" * 300),
        )
    )

    (detail,) = proposal.not_stored
    assert detail.startswith("rights: line one line two x")
    assert detail.endswith("…") and len(detail) == len("rights: ") + 120


@pytest.mark.parametrize(
    "claims",
    [(), (MetadataClaim("title", " "),), (MetadataClaim("title", 1984),)],
)
def test_a_record_without_a_text_title_cannot_become_a_work(
    claims: tuple[MetadataClaim, ...],
) -> None:
    with pytest.raises(PromotionError, match="no title"):
        propose_work(_record(*claims))


def test_proposal_projects_to_json_values() -> None:
    proposal = WorkProposal("T", match_identifiers=(("isbn", "1"),))

    assert proposal.to_dict() == {
        "title": "T",
        "authors": [],
        "languages": [],
        "description": None,
        "match_identifiers": [["isbn", "1"]],
        "not_stored": [],
    }
