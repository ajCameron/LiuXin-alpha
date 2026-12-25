"""
Manage curated identifier values and their direct Catalog ownership fields.

Logical comparison normalizes scheme/value pairs across stored copies. Assignment
updates a compatible row or copies one owned elsewhere; ownership is stored on
entity_identifiers itself, not a relationship table. Primary flags are separate
from matching. Complete WEMI replacement has an encompassing macro transaction.
Raw Item observations belong to the separate item_identifiers repository.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import ClassVar

from LiuXin_alpha_plugins.api.database.query_types import IdentifierMatch
from LiuXin_alpha.metadata.identifiers import normalise_identifier_scheme

from ..api.common import (
    CatalogMutationError,
    EntityId,
    IdentifierCandidate,
    MatchResult,
    RowInput,
    RowMapping,
    WemiLevel,
)
from .base import WEMI_TABLES, BaseRepository


class IdentifierRepository(BaseRepository):
    """
    Normalize, find, assign, and replace curated identifiers for WEMI entities and Agents.

    Borrow the database through BaseRepository. Generic create and update validate a
    complete scheme/value pair through the same normalization used for matching;
    partial pair updates combine their input with the stored row first. Matching
    requires a bound repository group and chooses a stored copy without deciding
    bibliographic-owner ambiguity. Assignment may return a different row ID, which
    callers must retain.

    Example:
        >>> repository = IdentifierRepository(None)
        >>> candidate = repository.normalise(IdentifierCandidate('ISBN-13', '978-0-306-40615-7'))
        >>> candidate.identifier_type, candidate.normalised_value
        ('isbn13', '9780306406157')
    """

    table_name = "entity_identifiers"
    id_column = "entity_identifier_id"
    _scheme_column: ClassVar[str] = "entity_identifier_scheme"
    _value_column: ClassVar[str] = "entity_identifier_value"
    input_aliases: ClassVar[Mapping[str, str]] = {
        "id": "entity_identifier_id",
        "identifier_type": "entity_identifier_scheme",
        "scheme": "entity_identifier_scheme",
        "value": "entity_identifier_value",
        "source": "entity_identifier_provenance",
        "provenance": "entity_identifier_provenance",
        "is_primary": "entity_identifier_is_primary",
        "level": "entity_identifier_entity_type",
        "entity_type": "entity_identifier_entity_type",
        "entity_id": "entity_identifier_entity_id",
    }

    def _prepare_write(
        self,
        data: RowInput,
        *,
        existing: RowMapping | None = None,
    ) -> dict[str, object]:
        """
        Validate and normalize the complete curated identifier pair before persistence.

        Resolve aliases through the base hook. Creation requires both scheme and value. For an
        update, combine omitted pair fields with the stored row so changing either half cannot
        bypass scheme-specific validation. An empty update remains a no-op. When either pair field
        changes, return both canonical scheme and stripped original value in the payload so the
        database receives one complete validated pair. Changes to ownership or provenance validate
        the existing pair without silently rewriting it.

        Explicit primary flags accept None, booleans and integer 0/1; booleans become
        integers in the write payload. Unknown nonblank schemes remain supported by shared
        identifier normalization. Validation failures occur before insert_row or update_row.

        Example:
            Updating only the value of a stored UUID still validates that value as a UUID because
            the stored scheme participates in the candidate assembled here.


        :param data: Public aliases or physical identifier columns supplied to create or update.
        :param existing: Stored identifier row for an update, or None for creation.
        :return: New physical-column payload containing a validated pair when that pair changes.
        :raises CatalogMutationError: If creation or a malformed historical row lacks either pair field.
        :raises TypeError: If scheme/value is not text or an explicit primary flag has an unsupported type.
        :raises ValueError: If text is invalid or an integer primary flag is outside 0/1.
        """

        payload = super()._prepare_write(data, existing=existing)
        if existing is not None and not payload:
            return payload

        primary = payload.get("entity_identifier_is_primary")
        if primary is not None:
            if not isinstance(primary, int):
                raise TypeError("is_primary must be None, a boolean, or integer 0/1")
            if primary not in (0, 1):
                raise ValueError("is_primary must be 0 or 1 when an integer is supplied")
            payload["entity_identifier_is_primary"] = int(primary)

        scheme_present = self._scheme_column in payload or (
            existing is not None and self._scheme_column in existing
        )
        value_present = self._value_column in payload or (
            existing is not None and self._value_column in existing
        )
        if not scheme_present or not value_present:
            raise CatalogMutationError(
                "curated identifier writes require both a scheme and value"
            )

        scheme = payload.get(
            self._scheme_column,
            None if existing is None else existing[self._scheme_column],
        )
        value = payload.get(
            self._value_column,
            None if existing is None else existing[self._value_column],
        )
        if not isinstance(scheme, str) or not isinstance(value, str):
            raise TypeError("identifier scheme and value must be strings")
        candidate = self.normalise(IdentifierCandidate(scheme, value))

        pair_changes = existing is None or any(
            column in payload for column in (self._scheme_column, self._value_column)
        )
        if pair_changes:
            payload[self._scheme_column] = candidate.identifier_type
            payload[self._value_column] = candidate.value
        return payload

    def normalise(self, candidate: IdentifierCandidate) -> IdentifierCandidate:
        """
        Build a canonical comparison candidate without accessing storage.

        Delegate to the shared matching policy: canonicalize scheme aliases, validate
        ISBN checksum/length and UUID syntax, and apply DOI/OCLC prefix rules. Other
        schemes retain stripped, case-sensitive comparison text. A truthy normalised_value
        override takes precedence over the original value. Preserve the stripped original
        value separately from comparison text and retain source/hints references; neither
        provenance nor hints are validated here. The input candidate is not mutated.

        Example:
            >>> from LiuXin_alpha.catalog.repositories.identifiers import IdentifierRepository
            >>> candidate = IdentifierRepository(None).normalise(IdentifierCandidate('DOI', ' https://doi.org/10.1000/ABC '))
            >>> candidate.identifier_type, candidate.value, candidate.normalised_value
            ('doi', 'https://doi.org/10.1000/ABC', '10.1000/abc')


        :param candidate: IdentifierCandidate containing scheme, original value, and optional comparison override/provenance/hints.
        :return: New candidate with a canonical scheme and scheme-specific normalised_value.
        :raises TypeError: If the candidate or its scheme/original value has the wrong type.
        :raises ValueError: If scheme/value text is empty or scheme-specific validation fails.
        :raises Exception: Invalid normalized overrides propagate failures from shared normalization.
        """

        from ..matching.policy import normalise_identifier

        return normalise_identifier(candidate)

    def find(self, *, identifier_type: str, value: str) -> RowMapping | None:
        """
        Return the first stored row matching normalized scheme and value, regardless of owner.

        Validate both arguments as strings and normalize the incoming candidate before
        lookup in ascending identifier-ID order. Supported drivers use indexed SQL
        comparison; other adapters stream bounded pages. For stored comparisons,
        convert its raw scheme/value columns to strings (false-valued fields become empty)
        and normalize them, skipping TypeError/ValueError failures. Compare canonical
        scheme and normalised_value, ignoring provenance, primary flags, and ownership.
        Duplicate logical copies do not cause ambiguity; the first is returned unchanged.

        Example:
            >>> row = catalog.identifiers.find(identifier_type='doi', value='doi:10.1000/abc')  # doctest: +SKIP


        :param identifier_type: Scheme string or supported alias to normalize.
        :param value: Original identifier value string to normalize and compare.
        :return: First matching shallow row mapping, or None when no stored row matches.
        :raises TypeError: If either argument is not a string.
        :raises ValueError: If incoming normalization rejects the scheme/value.
        :raises Exception: Database reads and other row-processing errors propagate.
        """

        if not isinstance(identifier_type, str) or not isinstance(value, str):
            raise TypeError("identifier_type and value must be strings")
        wanted = self.normalise(IdentifierCandidate(identifier_type, value))
        rows = self._matching_rows(
            IdentifierMatch(
                self._scheme_column,
                self._value_column,
                wanted.identifier_type,
                wanted.normalised_value,
            ),
            limit=1,
        )
        if rows is not None:
            return next(iter(rows), None)
        for row in self._scan_rows():
            try:
                existing = self.normalise(
                    IdentifierCandidate(
                        str(row.get("entity_identifier_scheme") or ""),
                        str(row.get("entity_identifier_value") or ""),
                    )
                )
            except (TypeError, ValueError):
                continue
            if existing.identifier_type == wanted.identifier_type and (
                existing.normalised_value == wanted.normalised_value
            ):
                return row
        return None

    def match(self, candidate: IdentifierCandidate) -> MatchResult:
        """
        Select one logical identifier storage copy with explained normalized evidence.

        Construct IdentifierMatcher with the borrowed database and bound repository group.
        It scans and sorts matching copies by storage ID, without owner/provenance filters
        or matching-policy thresholds. Multiple owners do not create ambiguity here;
        Work/Agent matchers resolve bibliographic ownership separately. The standard
        matcher reports a match or no-match and does not write to storage.

        Example:
            >>> result = catalog.identifiers.match(IdentifierCandidate('DOI', 'doi:10.1000/abc'))  # doctest: +SKIP


        :param candidate: Logical identifier with raw value or a normalized comparison override.
        :return: Explained first-copy MatchResult, or no_match when no normalized copy exists.
        :raises Exception: Incoming normalization, missing repository binding, and row-processing failures propagate.
        """

        from ..matching.identifier_matcher import IdentifierMatcher

        return IdentifierMatcher(self.db, self.repositories).best(candidate)

    def match_or_create(self, candidate: IdentifierCandidate) -> EntityId:
        """
        Reuse a matching storage copy or insert an initially unowned logical identifier.

        Normalize the candidate, then match across all owners. A successful match is
        returned without updating its spelling, provenance, primary flag, or ownership.
        Otherwise insert the canonical scheme, stripped original value, and source; the
        comparison override and hints are not stored. No encompassing transaction or
        concurrent uniqueness guarantee joins matching to insertion. The concrete matcher
        returns match/no-match; this wrapper does not separately reject other decisions.

        Example:
            >>> identifier_id = catalog.identifiers.match_or_create(IdentifierCandidate('doi', 'https://doi.org/10.1000/ABC', source='publisher'))  # doctest: +SKIP


        :param candidate: Identifier to normalize and match, with source used only for a new row.
        :return: Existing matching row ID, possibly already owned, or a new unowned row ID.
        :raises Exception: Normalization, binding, matching, field-validation, and insertion failures propagate.
        """

        normalised = self.normalise(candidate)
        match = self.match(normalised)
        if match.is_match:
            assert match.entity_id is not None
            return match.entity_id
        return self.create(
            {
                "identifier_type": normalised.identifier_type,
                "value": normalised.value,
                "source": normalised.source,
            }
        )

    def link_to_wemi(
        self,
        *,
        identifier_id: EntityId,
        level: WemiLevel,
        entity_id: EntityId,
        priority: int | None = None,
    ) -> EntityId:
        """
        Assign a curated identifier to a WEMI owner, copying an incompatible owned row.

        Validate level, require the owner and identifier, then update a compatible row or
        create a copy while leaving the original owner unchanged. Ownership lives directly
        on entity_identifiers, not a link table. Priority only controls the primary flag:
        zero sets it, any other integer clears it, and None preserves it even on a copy.
        No ranking value is stored. Generated SQLite guards reject a second primary for the same
        owner and scheme. There is no outer transaction across this method's reads and
        write; callers can supply one.

        Example:
            >>> assigned_id = catalog.identifiers.link_to_wemi(identifier_id=identifier_id, level='manifestation', entity_id=manifestation_id, priority=0)  # doctest: +SKIP


        :param identifier_id: Existing curated identifier row to assign or copy.
        :param level: work, expression, manifestation, or item, selecting the owner table/type.
        :param entity_id: Existing owner ID, validated before the identifier and priority.
        :param priority: Non-boolean integer controlling is_primary, or None to retain its stored value.
        :return: Assigned row ID; a copy has a new ID that callers must use.
        :raises ValueError: If level is unknown or an ID is negative.
        :raises TypeError: If an ID or supplied priority is not an accepted integer.
        :raises CatalogNotFoundError: If the owner or identifier does not exist.
        """

        if level not in WEMI_TABLES:
            raise ValueError(f"unknown WEMI level: {level!r}")
        return self._assign(
            identifier_id=identifier_id,
            entity_type=level,
            entity_table=WEMI_TABLES[level],
            entity_id=entity_id,
            priority=priority,
        )

    def link_to_agent(
        self,
        *,
        identifier_id: EntityId,
        agent_id: EntityId,
        priority: int | None = None,
    ) -> EntityId:
        """
        Assign a curated identifier to an Agent using direct ownership and copy semantics.

        Require the Agent before the identifier and priority checks. A row compatible
        with this owner is updated; one owned elsewhere is copied without changing the
        original. No existing equivalent row at the destination is sought. Priority sets
        only is_primary (zero true, other integers false); None retains the existing flag.
        The assignment does not add an encompassing transaction; generated SQLite guards enforce
        primary uniqueness for the owner and scheme.

        Example:
            >>> assigned_id = catalog.identifiers.link_to_agent(identifier_id=identifier_id, agent_id=agent_id, priority=0)  # doctest: +SKIP


        :param identifier_id: Existing identifier row to update or copy.
        :param agent_id: Existing Agent owner ID, checked first.
        :param priority: Non-boolean integer controlling the primary flag, or None to preserve it.
        :return: Assigned identifier row ID, which differs from the input when copied.
        :raises CatalogNotFoundError: If the Agent or identifier is missing.
        :raises TypeError: If an ID or explicit priority has an invalid type.
        :raises ValueError: If an ID is negative.
        """

        return self._assign(
            identifier_id=identifier_id,
            entity_type="agent",
            entity_table="agents",
            entity_id=agent_id,
            priority=priority,
        )

    def _assign(
        self,
        *,
        identifier_id: EntityId,
        entity_type: str,
        entity_table: str,
        entity_id: EntityId,
        priority: int | None,
    ) -> EntityId:
        """
        Update compatible ownership fields or copy an identifier for a different owner.

        Require the destination row, copy the required identifier mapping, then validate
        priority when supplied. Each existing ownership component must independently be
        None or equal to its requested value for in-place update; partially filled but
        compatible ownership is completed too. Otherwise copy all fields except the ID
        and names ending in _timestamp_ep_k, then overwrite ownership and any requested
        primary flag. Retain other fields, including provenance and a preserved primary
        flag when priority is None. No destination deduplication or outer transaction is
        performed; CRUD/schema constraints determine write behavior.

        Example:
            >>> assigned_id = catalog.identifiers._assign(identifier_id=identifier_id, entity_type='agent', entity_table='agents', entity_id=agent_id, priority=None)  # doctest: +SKIP


        :param identifier_id: Existing identifier ID to read before choosing update or copy.
        :param entity_type: Ownership discriminator stored on the assigned row.
        :param entity_table: Destination table checked independently of the supplied discriminator.
        :param entity_id: Existing destination row ID, required before identifier lookup.
        :param priority: None to preserve is_primary, zero to set it, or another non-boolean integer to clear it.
        :return: Original identifier ID after update, or newly inserted copy ID.
        :raises CatalogNotFoundError: If either required row is absent.
        :raises TypeError: If ID or priority validation fails.
        :raises Exception: Schema validation, update, or copy insertion errors propagate.
        """

        self._require_table_row(entity_table, entity_id)
        row = dict(self.require(identifier_id))
        current_level = row.get("entity_identifier_entity_type")
        current_id = row.get("entity_identifier_entity_id")
        changes = {
            "entity_identifier_entity_type": entity_type,
            "entity_identifier_entity_id": entity_id,
        }
        if priority is not None:
            if not isinstance(priority, int) or isinstance(priority, bool):
                raise TypeError("priority must be an integer or None")
            changes["entity_identifier_is_primary"] = int(priority == 0)
        if current_level in (None, entity_type) and current_id in (None, entity_id):
            self.update(identifier_id, changes)
            return identifier_id
        copied = {
            key: value
            for key, value in row.items()
            if key != self.id_column and not key.endswith("_timestamp_ep_k")
        }
        copied.update(changes)
        return self.create(copied)

    def list_for_wemi(self, *, level: WemiLevel, entity_id: EntityId) -> Sequence[RowMapping]:
        """
        Read curated identifier rows directly owned by one WEMI entity.

        Validate level and require the owner before scanning all identifier rows. Filter
        by exact ownership type and ID in Python, retaining requested ascending storage-ID
        order. Return all primary and non-primary rows, without value normalization,
        logical deduplication, or added _catalog_link metadata. Reads have no encompassing
        snapshot transaction.

        Example:
            >>> rows = catalog.identifiers.list_for_wemi(level='work', entity_id=work_id)  # doctest: +SKIP


        :param level: WEMI level selecting the ownership discriminator and source table.
        :param entity_id: Existing owner ID required before scanning identifiers.
        :return: Tuple of shallow identifier mappings with matching direct ownership fields.
        :raises ValueError: If level is unknown or the owner ID is negative.
        :raises TypeError: If the owner ID is not a non-boolean integer.
        :raises CatalogNotFoundError: If the WEMI owner is absent, even when it would have no identifiers.
        """

        if level not in WEMI_TABLES:
            raise ValueError(f"unknown WEMI level: {level!r}")
        return self._list_for_owner(
            entity_type=level,
            entity_table=WEMI_TABLES[level],
            entity_id=entity_id,
        )

    def primary_values_for_wemi(
        self,
        *,
        level: WemiLevel,
        entity_id: EntityId,
    ) -> Mapping[str, str]:
        """
        Project stored scheme/value strings from rows with a truthy primary flag.

        Read the owner's identifiers through list_for_wemi and skip false-valued primary
        flags. Both scheme and value must be strings, but this method does not normalize,
        trim, or validate their contents. Duplicate exact stored scheme keys raise; case
        variants remain distinct keys. It neither chooses one duplicate nor repairs data.
        Non-primary rows remain accessible through list_for_wemi.

        Example:
            >>> primary = catalog.identifiers.primary_values_for_wemi(level='work', entity_id=work_id)  # doctest: +SKIP


        :param level: WEMI level whose identifiers should be projected.
        :param entity_id: Existing owner ID required by the underlying listing call.
        :return: New dict of stored scheme strings to stored value strings, possibly empty.
        :raises CatalogMutationError: If a primary row lacks string scheme/value or repeats an exact scheme key.
        :raises Exception: Owner validation and identifier-read failures propagate.
        """

        result: dict[str, str] = {}
        for row in self.list_for_wemi(level=level, entity_id=entity_id):
            if not row.get("entity_identifier_is_primary"):
                continue
            scheme = row.get("entity_identifier_scheme")
            value = row.get("entity_identifier_value")
            if not isinstance(scheme, str) or not isinstance(value, str):
                raise CatalogMutationError(
                    "primary identifier rows require string scheme and value"
                )
            if scheme in result:
                raise CatalogMutationError(
                    f"multiple primary identifiers exist for scheme {scheme!r}"
                )
            result[scheme] = value
        return result

    def list_for_level(self, level: WemiLevel) -> Sequence[RowMapping]:
        """Read curated identifiers at one WEMI level in row-ID order.

        Includes primary and alternative values. This inventory read does not
        validate each owner or include raw Item observations.
        """
        if level not in WEMI_TABLES:
            raise ValueError(f"unknown WEMI level: {level!r}")
        return tuple(
            dict(row)
            for row in self._macros.get_rows(
                self.table_name,
                where={"entity_identifier_entity_type": level},
                order_by=(self.id_column,),
            )
        )

    def clear_for_wemi(
        self, *, level: WemiLevel, entity_id: EntityId, scheme: str | None = None
    ) -> None:
        """Atomically remove an owner's identifiers, optionally by scheme.

        Scheme aliases share the metadata normalizer. Generic ``isbn`` removes
        both ISBN lengths. Other owners and raw Item observations are untouched.
        Missing owners raise CatalogNotFoundError, even when nothing matches.
        """
        selected = None if scheme is None else normalise_identifier_scheme(scheme)
        schemes = {"isbn", "isbn10", "isbn13"} if selected == "isbn" else {selected}
        with self._macros.transaction():
            for row in self.list_for_wemi(level=level, entity_id=entity_id):
                if (
                    selected is None
                    or normalise_identifier_scheme(row["entity_identifier_scheme"])
                    in schemes
                ):
                    self.delete(row[self.id_column])

    def set_primary_for_wemi(
        self,
        *,
        level: WemiLevel,
        entity_id: EntityId,
        scheme: str,
        value: str | None,
    ) -> EntityId | None:
        """Select one primary value for a scheme, retaining alternative values.

        Validate through the shared identifier policy before writes. Equivalent
        values reuse the first owned row and preserve its spelling/provenance.
        Other schemes and owners are untouched. None clears the scheme; empty
        strings are invalid. Generic ISBN clearing removes both ISBN lengths.
        All demotions and insertion/promotion share the caller's transaction.
        """
        if level not in WEMI_TABLES:
            raise ValueError(f"unknown WEMI level: {level!r}")
        if value is None:
            normalise_identifier_scheme(scheme)
            self.clear_for_wemi(level=level, entity_id=entity_id, scheme=scheme)
            return None
        candidate = self.normalise(IdentifierCandidate(scheme, value))
        schemes = {candidate.identifier_type}
        if candidate.identifier_type in {"isbn10", "isbn13"}:
            schemes.add("isbn")
        with self._macros.transaction():
            selected_id = None
            rows = self.list_for_wemi(level=level, entity_id=entity_id)
            for row in rows:
                stored_scheme = normalise_identifier_scheme(
                    row["entity_identifier_scheme"]
                )
                if stored_scheme not in schemes:
                    continue
                existing = self.normalise(
                    IdentifierCandidate(
                        row["entity_identifier_scheme"], row["entity_identifier_value"]
                    )
                )
                if existing.identifier_type != candidate.identifier_type:
                    continue
                if selected_id is None and (
                    existing.normalised_value == candidate.normalised_value
                ):
                    selected_id = row[self.id_column]
                self.update(row[self.id_column], {"is_primary": False})
            if selected_id is None:
                return self.create(
                    {
                        "level": level,
                        "entity_id": entity_id,
                        "scheme": candidate.identifier_type,
                        "value": candidate.value,
                        "is_primary": True,
                    }
                )
            self.update(
                selected_id, {"scheme": candidate.identifier_type, "is_primary": True}
            )
            return selected_id

    def replace_for_wemi(
        self,
        *,
        level: WemiLevel,
        entity_id: EntityId,
        identifiers: Mapping[str, str],
    ) -> Mapping[str, EntityId]:
        """
        Atomically replace every curated identifier row owned by one WEMI entity.

        Validate level and the string mapping, normalize all candidates, and reject
        duplicate canonical schemes before opening a transaction or checking the owner.
        Inside the transaction, demote the owner's existing primaries, match/create each
        logical value, assign it with priority zero, then delete old owned rows not
        selected. Demotion permits replacing a value without temporarily storing two
        primaries; failure rolls back the original primary flags too.
        Copies protect other owners; reuse can retain earlier spelling/provenance. Every
        desired scheme is primary. An empty mapping still requires the owner and deletes
        all its identifiers, including non-primary rows. Failures roll back writes through
        the macro transaction. Returned IDs need not match earlier copies at this owner.

        Example:
            >>> assigned = catalog.identifiers.replace_for_wemi(level='work', entity_id=work_id, identifiers={'DOI': 'doi:10.1000/abc'})  # doctest: +SKIP


        :param level: WEMI level selecting the owner table and ownership discriminator.
        :param entity_id: Existing owner ID checked after complete mapping validation, inside the transaction.
        :param identifiers: Complete desired mapping of nonblank scheme strings to nonblank value strings.
        :return: New dict of canonical schemes to the assigned row IDs in mapping iteration order.
        :raises TypeError: If identifiers is not a Mapping or contains non-string/blank keys or values.
        :raises ValueError: If level, an ID, or scheme-specific normalization is invalid.
        :raises CatalogMutationError: If distinct mapping keys normalize to the same scheme.
        :raises CatalogNotFoundError: If the owner is absent.
        :raises Exception: Matching, assignment, deletion, and transaction failures propagate.
        """

        if level not in WEMI_TABLES:
            raise ValueError(f"unknown WEMI level: {level!r}")
        if not isinstance(identifiers, Mapping):
            raise TypeError("identifiers must be a string mapping")
        candidates: list[IdentifierCandidate] = []
        normalised_schemes: set[str] = set()
        for scheme, value in identifiers.items():
            if not isinstance(scheme, str) or not scheme.strip():
                raise TypeError("identifier schemes must be non-empty strings")
            if not isinstance(value, str) or not value.strip():
                raise TypeError("identifier values must be non-empty strings")
            candidate = self.normalise(IdentifierCandidate(scheme, value))
            if candidate.identifier_type in normalised_schemes:
                raise CatalogMutationError(
                    "identifiers contain a duplicate normalized scheme: "
                    f"{candidate.identifier_type!r}"
                )
            normalised_schemes.add(candidate.identifier_type)
            candidates.append(candidate)

        with self._macros.transaction():
            existing_rows = self.list_for_wemi(level=level, entity_id=entity_id)
            existing_ids = {row[self.id_column] for row in existing_rows}
            # The schema enforces one primary per owner/scheme at every statement.
            # Release those slots inside the same transaction before assigning the
            # complete replacement. Any later failure restores the original rows.
            for row in existing_rows:
                if row.get("entity_identifier_is_primary"):
                    self.update(row[self.id_column], {"is_primary": False})
            assigned: dict[str, EntityId] = {}
            assigned_ids: set[EntityId] = set()
            for candidate in candidates:
                identifier_id = self.match_or_create(candidate)
                assigned_id = self.link_to_wemi(
                    identifier_id=identifier_id,
                    level=level,
                    entity_id=entity_id,
                    priority=0,
                )
                assigned[candidate.identifier_type] = assigned_id
                assigned_ids.add(assigned_id)
            for identifier_id in existing_ids - assigned_ids:
                self.delete(identifier_id)
        return assigned

    def list_for_agent(self, agent_id: EntityId) -> Sequence[RowMapping]:
        """
        Read all curated identifier rows directly owned by an existing Agent.

        Require the Agent, then scan all identifier rows and retain exact agent-type and
        owner-ID matches in requested ascending storage-ID order. Return both primary
        and non-primary rows without normalization, logical deduplication, or relationship
        metadata. No read transaction or owner existence cache is added.

        Example:
            >>> identifiers = catalog.identifiers.list_for_agent(agent_id)  # doctest: +SKIP


        :param agent_id: Existing Agent ID required before the identifier scan.
        :return: Tuple of shallow Agent-owned identifier mappings in repository order.
        :raises CatalogNotFoundError: If the Agent is missing.
        :raises TypeError: If agent_id is not a non-boolean integer.
        :raises ValueError: If agent_id is negative.
        """

        return self._list_for_owner(
            entity_type="agent",
            entity_table="agents",
            entity_id=agent_id,
        )

    def _list_for_owner(
        self,
        *,
        entity_type: str,
        entity_table: str,
        entity_id: EntityId,
    ) -> Sequence[RowMapping]:
        """
        Require an owner and select exact direct-ownership matches in SQL.

        The owner table is used only for existence validation; the discriminator is an
        independent equality filter. Filter the stored discriminator and owner ID in
        SQL, retaining ID order and shallow row mappings. Do not normalize values, inspect primary
        flags, deduplicate logical identifiers, or open an enclosing read transaction.

        Example:
            >>> rows = catalog.identifiers._list_for_owner(entity_type='agent', entity_table='agents', entity_id=agent_id)  # doctest: +SKIP


        :param entity_type: Exact ownership discriminator to compare on stored rows.
        :param entity_table: Table containing the required owner row.
        :param entity_id: Nonnegative non-boolean owner ID, also used in the equality filter.
        :return: Tuple of matching shallow mappings in requested ascending identifier-ID order.
        :raises CatalogNotFoundError: If the required owner row is absent.
        :raises Exception: ID validation and database reads propagate their failures.
        """

        self._require_table_row(entity_table, entity_id)
        return tuple(
            self._as_mapping(row)
            for row in self._metadata_sql().get_entity_identifiers_for_owners(
                [entity_id], entity_type=entity_type
            )[entity_id]
        )


__all__ = ["IdentifierRepository"]
