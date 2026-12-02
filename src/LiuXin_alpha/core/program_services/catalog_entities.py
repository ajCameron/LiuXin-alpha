"""
Read, match, create, update and delete Catalog entities for Core.

Each request names one of a closed set of Catalog repositories. Writes go
through that repository, then reconcile Core's caches before returning a
receipt; a reconciliation failure can follow an applied write. Request shapes
are declared by the ``catalog_entities`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.catalog.api.common import CatalogInUseError
from LiuXin_alpha.catalog.api.repositories import CATALOG_REPOSITORY_NAMES
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import _mapping, _payload

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


_CATALOG_REPOSITORIES = frozenset(CATALOG_REPOSITORY_NAMES)


_MATCHABLE_REPOSITORIES = _CATALOG_REPOSITORIES - {"titles"}


_PARENT_SCOPED_REPOSITORIES = frozenset(
    {
        "expressions",
        "manifestations",
        "items",
        "item_identifiers",
    }
)


# Deleting these while linked would silently detach them from other entities.
_DETACH_GUARDED_REPOSITORIES = frozenset({"tags", "labels", "ratings", "agents"})


_TREE_REPOSITORIES = frozenset({"genres", "subjects", "series"})


# Todo: We should be able to do better for the typing, possibly with seperate methods for each name repo
def _repository(runtime: CoreRuntime, payload: Mapping[str, Any]) -> Any:
    """
    Resolve an allowlisted Catalog repository through for_name, falling back to named attributes only if unavailable.

    Resolver failures propagate without attribute fallback. Repository names
    are stripped but case-sensitive; arbitrary Catalog attributes are not accepted.

    Example:
        >>> repository = _repository(runtime, {"repository": "works"})  # doctest: +SKIP


    :param runtime: Runtime whose Catalog service exposes the repository registry.
    :param payload: Request mapping with a required allowlisted repository name.
    :return: Repository object resolved by the registry or compatible attribute-only adapter.
    :raises CoreDispatchError: If repository text is absent/blank or outside the allowed set.
    """
    name = _required_text(
        payload,
        "repository",
        choices=_CATALOG_REPOSITORIES,
    )
    repositories = runtime.services.catalog.repositories
    resolver = getattr(repositories, "for_name", None)
    if callable(resolver):
        return resolver(name)

    # Lightweight alternate Core test/composition adapters may predate the
    # registry convenience while still exposing the declared attributes.
    return getattr(repositories, name)


# Todo@ Should be typeable
# Todo: Facility for multiple matches?
def _catalog_candidate(
    payload: Mapping[str, Any],
    repository_name: str,
) -> Any:
    """
    Build an identifier or metadata matching candidate from shallow-copied payload data and provenance hints.

    Identifier repositories require stripped identifier_type/value text and
    pass normalised_value through unchanged. Other repositories retain the
    candidate mapping as metadata data. Source text is not stripped; hints
    defaults empty but explicit None is invalid. No matching or persistence occurs.

    Example:
        >>> candidate = _catalog_candidate({"candidate": {"title": "A Book"}}, "works")
        >>> candidate.data["title"]
        'A Book'


    :param payload: Request with required Mapping candidate, optional source, and optional Mapping hints.
    :param repository_name: identifiers/item_identifiers selects IdentifierCandidate; other names select MetadataCandidate.
    :return: Typed candidate with supplied evidence, without repository-driven normalization.
    :raises CoreDispatchError: If candidate/hints or required identifier fields fail validation.
    """
    from LiuXin_alpha.catalog.api.common import (
        IdentifierCandidate,
        MetadataCandidate,
    )

    candidate_data = _mapping(payload, "candidate")
    source = None if payload.get("source") is None else str(payload.get("source"))
    hints_raw = payload.get("hints", {})
    if not isinstance(hints_raw, Mapping):
        raise CoreDispatchError("`hints` must be an object.")
    if repository_name in {"identifiers", "item_identifiers"}:
        return IdentifierCandidate(
            identifier_type=_required_text(
                candidate_data,
                "identifier_type",
            ),
            value=_required_text(candidate_data, "value"),
            normalised_value=candidate_data.get("normalised_value"),
            source=source,
            hints=dict(hints_raw),
        )
    return MetadataCandidate(
        data=candidate_data,
        source=source,
        hints=dict(hints_raw),
    )


def catalog_entity_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Retrieve one entity through an allowlisted Catalog repository's optional get operation.

    The repository owns missing-entity behavior; this adapter does not replace
    a returned None with an error or require a concrete entity record type.

    Example:
        >>> result = catalog_entity_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying the Catalog repository registry.
    :param query: Query with repository name and required integer entity_id.
    :return: Repository label and the entity value returned by get, possibly None.
    """
    payload = _payload(query)
    repository = _repository(runtime, payload)
    return {
        "repository": _required_text(payload, "repository"),
        "entity": repository.get(_required_int(payload, "entity_id")),
    }


def catalog_entity_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Request a repository-ordered entity page and materialize the returned iterable.

    Limit defaults to 100 and offset to zero, both nonnegative with no upper
    cap. Explicit None becomes zero, not an unbounded limit. The repository
    controls ordering and page semantics; no total or completeness is inferred.

    Example:
        >>> page = catalog_entity_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing the selected Catalog repository.
    :param query: Query with repository and optional limit/offset fields.
    :return: Repository name, entities list, and the bounds passed to list.
    """
    payload = _payload(query)
    repository = _repository(runtime, payload)
    limit = int(optional_int(payload, "limit", default=100, minimum=0) or 0)
    offset = int(optional_int(payload, "offset", default=0, minimum=0) or 0)
    rows = repository.list(limit=limit, offset=offset)
    return {
        "repository": _required_text(payload, "repository"),
        "entities": list(rows),
        "limit": limit,
        "offset": offset,
    }


def catalog_match(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> Any:
    """
    Obtain a repository's explained candidate-match decision without invoking creation.

    Titles are excluded. Expressions, Manifestations, Items, and Item identifiers
    require parent_id; Item identifier matching receives it as keyword item_id,
    while other scoped repositories receive it positionally. The decision is
    not collapsed to a boolean or an arbitrarily selected ID.

    Example:
        >>> decision = catalog_match(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying the matchable Catalog repository.
    :param query: Query with repository, Mapping candidate, optional source/hints, and scope-dependent parent_id.
    :return: Repository's matching decision, including its evidence and ambiguity information.
    """
    payload = _payload(query)
    repository_name = _required_text(
        payload,
        "repository",
        choices=_MATCHABLE_REPOSITORIES,
    )
    repository = _repository(runtime, payload)
    candidate = _catalog_candidate(payload, repository_name)
    if repository_name == "item_identifiers":
        return repository.match(
            candidate,
            item_id=_required_int(payload, "parent_id"),
        )
    if repository_name in _PARENT_SCOPED_REPOSITORIES:
        return repository.match(
            _required_int(payload, "parent_id"),
            candidate,
        )
    return repository.match(candidate)


def catalog_entity_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create an entity through its Catalog repository, read it back, and reconcile read-side state.

    The repository validates entity data. ID conversion, required readback, or
    reconciliation can fail after creation; the adapter adds no rollback scope.

    Example:
        >>> receipt = catalog_entity_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying repository creation and service reconciliation.
    :param command: Command with allowlisted repository name and Mapping data.
    :return: Reconciled receipt containing repository name, integer entity_id, and required entity readback.
    """
    payload = _payload(command)
    name = _required_text(payload, "repository")
    repository = _repository(runtime, payload)
    entity_id = repository.create(_mapping(payload, "data"))
    return runtime.services.reconcile(
        {
            "repository": name,
            "entity_id": int(entity_id),
            "entity": repository.require(entity_id),
        },
    )


def catalog_entity_match_or_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Reuse or create a candidate according to repository policy, then read back and reconcile.

    Titles are excluded. Parent-scoped repositories, including Item identifiers,
    receive parent_id as the first argument. Readback and reconciliation run
    even when an existing entity was reused; no created-versus-matched flag is
    inferred. Repository ambiguity/conflict errors remain visible.

    Example:
        >>> receipt = catalog_entity_match_or_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing matching repositories and post-operation reconciliation.
    :param command: Command with repository, candidate, optional source/hints, and parent_id when scoped.
    :return: Reconciled repository/entity_id/entity receipt without a creation-status claim.
    """
    payload = _payload(command)
    name = _required_text(
        payload,
        "repository",
        choices=_MATCHABLE_REPOSITORIES,
    )
    repository = _repository(runtime, payload)
    candidate = _catalog_candidate(payload, name)
    if name in _PARENT_SCOPED_REPOSITORIES:
        entity_id = repository.match_or_create(
            _required_int(payload, "parent_id"),
            candidate,
        )
    else:
        entity_id = repository.match_or_create(candidate)
    return runtime.services.reconcile(
        {
            "repository": name,
            "entity_id": int(entity_id),
            "entity": repository.require(entity_id),
        },
    )


def catalog_entity_update(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Apply a repository-defined entity update, read the resulting entity, and reconcile.

    The update method's return value is ignored; required readback supplies
    the receipt. Readback or reconciliation can fail after the update succeeds.

    Example:
        >>> receipt = catalog_entity_update(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing the selected Catalog repository and reconciliation.
    :param command: Command with repository, entity_id, and Mapping data describing the update.
    :return: Reconciled repository/entity_id/entity receipt built from post-update readback.
    """
    payload = _payload(command)
    name = _required_text(payload, "repository")
    repository = _repository(runtime, payload)
    entity_id = _required_int(payload, "entity_id")
    repository.update(entity_id, _mapping(payload, "data"))
    return runtime.services.reconcile(
        {
            "repository": name,
            "entity_id": entity_id,
            "entity": repository.require(entity_id),
        },
    )


def catalog_entity_delete(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Require an entity before repository deletion and retain that pre-delete value in the receipt.

    deleted contains the former entity, not a boolean. The delete method's
    return value is ignored, and reconciliation follows deletion without an
    adapter-owned transaction or additional confirmation field.

    Tags, Labels, Ratings and Agents still linked to other entities, and tree
    vocabulary with attachments, are refused unless the optional ``detach``
    payload flag is true, matching the metadata API.

    Example:
        >>> receipt = catalog_entity_delete(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing required entity lookup, deletion, and reconciliation.
    :param command: Command identifying an allowlisted repository and entity_id,
        with an optional boolean ``detach``.
    :return: Reconciled receipt containing repository, entity_id, and the pre-delete entity as deleted.
    :raises CoreDispatchError: ``detach`` is present but not a boolean.
    :raises CatalogInUseError: The entity is linked and ``detach`` is not true.
    """
    payload = _payload(command)
    name = _required_text(payload, "repository")
    repository = _repository(runtime, payload)
    entity_id = _required_int(payload, "entity_id")
    detach = payload.get("detach", False)
    if not isinstance(detach, bool):
        raise CoreDispatchError("`detach` must be a boolean.")
    deleted = repository.require(entity_id)
    if name in _TREE_REPOSITORIES:
        repository.delete(entity_id, detach=detach)
    else:
        if name in _DETACH_GUARDED_REPOSITORIES and not detach:
            references = repository.link_references(entity_id)
            if references:
                raise CatalogInUseError(
                    f"{name} row {entity_id} is linked to other entities; "
                    "pass detach=true to remove those links with it",
                    references,
                )
        repository.delete(entity_id)
    return runtime.services.reconcile(
        {
            "repository": name,
            "entity_id": entity_id,
            "deleted": deleted,
        },
    )
