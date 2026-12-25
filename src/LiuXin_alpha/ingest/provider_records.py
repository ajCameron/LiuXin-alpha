"""
Promote one Provider record into a new Work and Expression, once.

This is the first step from "a source says" to "the catalogue holds": no files,
Manifestations or Items yet. The rules are the ones agreed for ingest on
2026-11-25, applied to one record:

* a record promoted before returns the Work and Expression it made, while they
  exist, and nothing is written; ``entity_sources`` remembers the link;
* a plausible existing Work never merges the record: it only flags a possible
  duplicate, because a wrong merge is worse than a reviewable copy;
* an author reuses an Agent only on a unique match; otherwise a new person is
  created, and an ambiguous match is flagged;
* languages are seeded constants: the first known one in record order becomes
  the Expression's language, and the rest are reported, never created.

The record's title becomes the Work's title and its description the Work's
comments. Everything else it says is reported as not stored. A promotion
writes in one metadata batch: Work, Expression, their primary link, author
credits, comments and the ``entity_sources`` links commit together or not at all.

See ``dev-docs/providers/promotion.md``.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from typing import Any

from LiuXin_alpha_plugins.providers.api import ProviderRecordRef, SourceRecord

from LiuXin_alpha.catalog.api.common import MetadataCandidate
from LiuXin_alpha.databases import entity_sources
from LiuXin_alpha.databases.entity_sources import EntitySource
from LiuXin_alpha.ingest.embedded_metadata.models import (
    DECISION_AMBIGUOUS,
    DECISION_ERROR,
    DECISION_REUSE,
    FLAG_AMBIGUOUS_NAME,
    FLAG_DUPLICATE_IN_CATALOGUE,
    FLAG_MATCH_ERROR,
    FLAG_NO_AUTHORS,
    FLAG_UNKNOWN_LANGUAGE,
    Resolution,
    WorkCheck,
)
from LiuXin_alpha.ingest.embedded_metadata.planning import NameResolver
from LiuXin_alpha.metadata.providers.promotion import (
    PromotionError,
    WorkProposal,
    propose_work,
)

ORIGIN = "providers.promote"
OUTCOME_NEW = "new"
OUTCOME_CREATED = "created"
OUTCOME_EXISTING = "existing"

__all__ = [
    "ORIGIN",
    "OUTCOME_CREATED",
    "OUTCOME_EXISTING",
    "OUTCOME_NEW",
    "Promotion",
    "PromotionError",
    "plan_promotion",
    "promote_record",
]


@dataclass(frozen=True, slots=True)
class Promotion:
    """
    Say what promoting one record would do, or did.

    Example:
        >>> from LiuXin_alpha.metadata.providers.promotion import WorkProposal
        >>> ref = ProviderRecordRef("gutenberg", "ebook", "84")
        >>> Promotion(ref, None, WorkProposal("Frankenstein"), "new").to_dict()["outcome"]
        'new'


    :ivar ref: The record.
    :ivar revision: The revision the source reported for the record read.
    :ivar proposal: What the record would become.
    :ivar outcome: ``new`` for a preview that would create, ``created`` after
        creating, or ``existing`` when an earlier promotion's Work still exists.
    :ivar work_id: The Work created or found.
    :ivar expression_id: The Expression created or found, if it still exists.
    :ivar authors: How each author name resolves, in proposal order.
    :ivar language: The language used, or None when no code is seeded.
    :ivar work_check: What the Work matcher said, for a new Work.
    :ivar flags: Reasons for a reviewer to look, as in ingest plans.
    :ivar not_stored: ``field: detail`` strings the catalogue will not keep.
    :ivar created: Count of new names created, by kind.
    :ivar sources: The ``entity_sources`` links written or found.
    """

    ref: ProviderRecordRef
    revision: str | None
    proposal: WorkProposal
    outcome: str
    work_id: int | None = None
    expression_id: int | None = None
    authors: tuple[Resolution, ...] = ()
    language: Resolution | None = None
    work_check: WorkCheck | None = None
    flags: tuple[str, ...] = ()
    not_stored: tuple[str, ...] = ()
    created: Mapping[str, int] = field(default_factory=dict)
    sources: tuple[EntitySource, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """
        Project the promotion for a JSON result.

        Example:
            >>> from LiuXin_alpha.metadata.providers.promotion import WorkProposal
            >>> ref = ProviderRecordRef("p", "k", "x")
            >>> Promotion(ref, "r1", WorkProposal("T"), "created", work_id=4).to_dict()["work_id"]
            4


        :return: Every field, with records projected and tuples as lists.
        """
        return {
            "ref": {
                "provider_id": self.ref.provider_id,
                "kind": self.ref.kind,
                "external_id": self.ref.external_id,
            },
            "revision": self.revision,
            "outcome": self.outcome,
            "work_id": self.work_id,
            "expression_id": self.expression_id,
            "proposal": self.proposal.to_dict(),
            "authors": [item.to_dict() for item in self.authors],
            "language": None if self.language is None else self.language.to_dict(),
            "work_check": None
            if self.work_check is None
            else self.work_check.to_dict(),
            "flags": list(self.flags),
            "not_stored": list(self.not_stored),
            "created": dict(self.created),
            "sources": [item.to_dict() for item in self.sources],
        }


def plan_promotion(record: SourceRecord, *, catalog: Any, database: Any) -> Promotion:
    """
    Preview what promoting a record would do, without writing.

    Example:
        >>> plan_promotion(record, catalog=services.catalog, database=db).outcome  # doctest: +SKIP
        'new'


    :param record: The record as the source returned it.
    :param catalog: Catalog for read-only lookups.
    :param database: Database whose macros open a read transaction.
    :return: ``existing`` with the earlier Work, or ``new`` with how names resolve.
    :raises PromotionError: If the record cannot become a Work.
    """
    proposal = propose_work(record)
    schema = _schema(database)
    with database.macros.read_transaction() as connection:
        links = entity_sources.for_record(connection, *_identity(record.ref), schema)
    existing = _existing(catalog, record, proposal, links)
    if existing is not None:
        return existing
    return _resolved(catalog, record, proposal)


def promote_record(
    record: SourceRecord, *, metadata: Any, catalog: Any, database: Any
) -> Promotion:
    """
    Create the record's Work and Expression in one metadata batch, or find the earlier ones.

    Example:
        >>> promote_record(record, metadata=services.metadata, catalog=services.catalog, database=db).outcome  # doctest: +SKIP
        'created'


    :param record: The record as the source returned it.
    :param metadata: Cache-aware metadata API whose ``batch`` owns the transaction.
    :param catalog: Catalog for lookups.
    :param database: Database whose macros run on the batch's transaction.
    :return: ``created`` with the new ids, or ``existing`` with the earlier ones.
    :raises PromotionError: If the record cannot become a Work or an author lookup fails;
        nothing is written.
    """
    proposal = propose_work(record)
    writer = _Writer(record, proposal, catalog=catalog, database=database)
    result: Promotion = metadata.batch(writer.write).result
    return result


class _Writer:
    """
    Write one record's promotion inside a metadata batch.

    Example:
        >>> _Writer(record, proposal, catalog=catalog, database=db).write(api)  # doctest: +SKIP
    """

    def __init__(
        self,
        record: SourceRecord,
        proposal: WorkProposal,
        *,
        catalog: Any,
        database: Any,
    ) -> None:
        """
        Bind the record, its proposal, the catalogue's lookups and the database.

        Example:
            >>> _Writer(record, proposal, catalog=None, database=None)._identity  # doctest: +SKIP
            ('gutenberg', 'ebook', '84')


        :param record: The record.
        :param proposal: Its proposal.
        :param catalog: Catalog for lookups.
        :param database: Database whose macros expose the batch's connection.
        :return: None.
        """
        self._record = record
        self._proposal = proposal
        self._catalog = catalog
        self._database = database
        self._schema = _schema(database)
        self._identity = _identity(record.ref)

    def write(self, api: Any) -> Promotion:
        """
        Find an earlier promotion under the record's lock, or create and link new rows.

        Example:
            >>> writer.write(api).outcome  # doctest: +SKIP
            'created'


        :param api: The batch's metadata API.
        :return: The promotion.
        :raises PromotionError: If an author lookup fails.
        :raises RuntimeError: If called outside a managed transaction.
        """
        connection = self._database.macros.current_transaction_connection()
        if connection is None:
            raise RuntimeError("Promotion requires the metadata batch's transaction")
        entity_sources.install(connection, self._schema)
        entity_sources.reserve(connection, *self._identity, self._schema)
        links = entity_sources.for_record(connection, *self._identity, self._schema)
        existing = _existing(self._catalog, self._record, self._proposal, links)
        if existing is not None:
            return existing
        planned = _resolved(self._catalog, self._record, self._proposal)
        created: dict[str, int] = {}
        agents = [self._agent(api, item, created) for item in planned.authors]
        work_id = int(api.works.create({"title": self._proposal.title}).result)
        expression: dict[str, Any] = {"label": "Text"}
        if planned.language is not None and planned.language.entity_id is not None:
            expression["language_id"] = int(planned.language.entity_id)
        expression_id = int(api.expressions.create(expression).result)
        api.mutations.link_wemi(
            parent_level="work",
            parent_id=work_id,
            child_level="expression",
            child_id=expression_id,
            primary=True,
            origin=ORIGIN,
        )
        self._attach(api, work_id, agents)
        sources = tuple(
            entity_sources.add(
                connection,
                EntitySource(
                    entity_type,
                    entity_id,
                    *self._identity,
                    self._record.revision,
                    ORIGIN,
                ),
                self._schema,
            )
            for entity_type, entity_id in (
                ("work", work_id),
                ("expression", expression_id),
            )
        )
        return replace(
            planned,
            outcome=OUTCOME_CREATED,
            work_id=work_id,
            expression_id=expression_id,
            created=created,
            sources=sources,
        )

    def _agent(self, api: Any, resolution: Resolution, created: dict[str, int]) -> int:
        """
        Reuse a uniquely matched Agent, or create a person.

        Example:
            >>> writer._agent(api, Resolution("Mary Shelley", "new"), {})  # doctest: +SKIP


        :param api: The batch's metadata API.
        :param resolution: How the name resolved.
        :param created: Counts to update when a person is created.
        :return: Agent id.
        :raises PromotionError: If the lookup failed.
        """
        if resolution.decision == DECISION_REUSE and resolution.entity_id is not None:
            return int(resolution.entity_id)
        if resolution.decision == DECISION_ERROR:
            raise PromotionError(
                f"Could not look up author {resolution.value!r}: {resolution.reason}"
            )
        created["agents"] = created.get("agents", 0) + 1
        return int(api.agents.create_person({"name": resolution.value}).result)

    def _attach(self, api: Any, work_id: int, agents: Sequence[int]) -> None:
        """
        Credit the authors in order and keep the description as the Work's comments.

        Example:
            >>> writer._attach(api, 1, [4, 5])  # doctest: +SKIP


        :param api: The batch's metadata API.
        :param work_id: The new Work.
        :param agents: Agent ids, first author first.
        :return: None.
        """
        if agents:
            # Each new credit ranks above the existing ones and higher ranks list
            # first, so crediting in reverse leaves the first author first.
            credits = [
                {"agent_id": agent_id, "role": "aut"} for agent_id in reversed(agents)
            ]
            api.mutations.attach_metadata(
                level="work", entity_id=work_id, data={"agents": credits}
            )
        if self._proposal.description is not None:
            api.comments.add_for_wemi(
                level="work", entity_id=work_id, text=self._proposal.description
            )


def _resolved(catalog: Any, record: SourceRecord, proposal: WorkProposal) -> Promotion:
    """
    Resolve a new promotion's names and language and check for a duplicate Work.

    Example:
        >>> _resolved(catalog, record, proposal).outcome  # doctest: +SKIP
        'new'


    :param catalog: Catalog for read-only lookups.
    :param record: The record.
    :param proposal: Its proposal.
    :return: A ``new`` promotion with resolutions, flags and what is not stored.
    """
    resolver = NameResolver(catalog)
    authors = tuple(resolver.agent(name) for name in proposal.authors)
    languages = [resolver.language(code) for code in proposal.languages]
    known = [item for item in languages if item.decision == DECISION_REUSE]
    language = known[0] if known else None
    not_stored = list(proposal.not_stored)
    not_stored.extend(
        f"language: {item.value}"
        + ("" if item.decision == DECISION_REUSE else " is not seeded")
        for item in languages
        if item is not language
    )
    check = _check_work(catalog, proposal)
    return Promotion(
        record.ref,
        record.revision,
        proposal,
        OUTCOME_NEW,
        authors=authors,
        language=language,
        work_check=check,
        flags=_flags(proposal, authors, languages, check),
        not_stored=tuple(not_stored),
    )


def _flags(
    proposal: WorkProposal,
    authors: Sequence[Resolution],
    languages: Sequence[Resolution],
    check: WorkCheck,
) -> tuple[str, ...]:
    """
    Collect review flags with ingest's names.

    Example:
        >>> _flags(WorkProposal("T"), [], [Resolution("zz", "unknown")], WorkCheck("no_match"))
        ('no_authors', 'unknown_language')


    :param proposal: The proposal.
    :param authors: Author resolutions.
    :param languages: Language resolutions.
    :param check: The Work matcher's decision.
    :return: Sorted flags.
    """
    flags: set[str] = set()
    if not proposal.authors:
        flags.add(FLAG_NO_AUTHORS)
    if any(item.decision == DECISION_AMBIGUOUS for item in authors):
        flags.add(FLAG_AMBIGUOUS_NAME)
    if any(item.decision == DECISION_ERROR for item in (*authors, *languages)):
        flags.add(FLAG_MATCH_ERROR)
    if any(item.decision not in (DECISION_REUSE, DECISION_ERROR) for item in languages):
        flags.add(FLAG_UNKNOWN_LANGUAGE)
    if check.flags_duplicate:
        flags.add(FLAG_DUPLICATE_IN_CATALOGUE)
    if check.decision == DECISION_ERROR:
        flags.add(FLAG_MATCH_ERROR)
    return tuple(sorted(flags))


def _check_work(catalog: Any, proposal: WorkProposal) -> WorkCheck:
    """
    Ask the Work matcher whether the catalogue already holds this Work.

    Title, authors and catalogue-known identifiers are offered as evidence, as
    ingest does for files. A failed match is reported, never raised.

    Example:
        >>> _check_work(catalog, proposal).decision  # doctest: +SKIP
        'no_match'


    :param catalog: Catalog exposing ``works.match``.
    :param proposal: The proposal.
    :return: The matcher's decision, or an ``error`` check.
    """
    hints: dict[str, Any] = {}
    if proposal.authors:
        hints["agents"] = list(proposal.authors)
    if proposal.match_identifiers:
        hints["identifiers"] = [
            {"scheme": scheme, "value": value}
            for scheme, value in proposal.match_identifiers
        ]
    try:
        result = catalog.works.match(
            MetadataCandidate({"title": proposal.title}, hints=hints)
        )
    except Exception as exc:  # Matching only flags; it must not stop a promotion.
        return WorkCheck(DECISION_ERROR, reason=f"{type(exc).__name__}: {exc}"[:300])
    return WorkCheck(
        decision=str(result.decision or "no_match"),
        work_id=None if result.entity_id is None else int(result.entity_id),
        alternatives=tuple(int(item) for item in result.alternatives),
        reason=str(result.reason or ""),
    )


def _existing(
    catalog: Any,
    record: SourceRecord,
    proposal: WorkProposal,
    links: Sequence[EntitySource],
) -> Promotion | None:
    """
    Return the earliest promotion whose Work still exists, with its Expression if it does.

    A promotion writes its Work's link and then its Expression's, and the
    record's lock keeps another promotion of the record from writing between
    them, so an Expression's link directly follows its Work's.

    Example:
        >>> _existing(catalog, record, proposal, []) is None  # doctest: +SKIP
        True


    :param catalog: Catalog whose repositories confirm the rows exist.
    :param record: The record.
    :param proposal: Its proposal.
    :param links: The record's ``entity_sources`` links, in write order.
    :return: An ``existing`` promotion, or None when no linked Work remains.
    """
    for index, link in enumerate(links):
        if link.entity_type != "work" or catalog.works.get(link.entity_id) is None:
            continue
        following = links[index + 1] if index + 1 < len(links) else None
        expression = (
            following
            if following is not None
            and following.entity_type == "expression"
            and catalog.expressions.get(following.entity_id) is not None
            else None
        )
        return Promotion(
            record.ref,
            record.revision,
            proposal,
            OUTCOME_EXISTING,
            work_id=link.entity_id,
            expression_id=None if expression is None else expression.entity_id,
            sources=(link,) if expression is None else (link, expression),
        )
    return None


def _identity(ref: ProviderRecordRef) -> tuple[str, str, str]:
    """
    Return the record's identity columns.

    Example:
        >>> _identity(ProviderRecordRef("gutenberg", "ebook", "84"))
        ('gutenberg', 'ebook', '84')


    :param ref: The record reference.
    :return: ``(provider_id, kind, external_id)``.
    """
    return ref.provider_id, ref.kind, ref.external_id


def _schema(database: Any) -> str | None:
    """
    Return the PostgreSQL schema the database's driver uses, or None for SQLite.

    Example:
        >>> from types import SimpleNamespace
        >>> _schema(SimpleNamespace(driver=SimpleNamespace(schema="lx")))
        'lx'


    :param database: The database.
    :return: The schema name, or None.
    """
    schema = getattr(getattr(database, "driver", None), "schema", None)
    return str(schema) if schema else None
