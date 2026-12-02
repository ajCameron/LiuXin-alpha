"""
Read and write Catalog entities, WEMI stacks and hydrated metadata for Core.

Writes go through Catalog repositories or the configured field writer, then
reconcile Core's caches before returning a receipt; a reconciliation failure can
follow an applied write. Reads hydrate through the configured read source.
Request shapes are declared by the matching endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.catalog.api.common import CatalogInUseError
from LiuXin_alpha.catalog.api.repositories import CATALOG_REPOSITORY_NAMES
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean, integer_value, optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.payloads import wemi_level as _wemi_level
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


# Todo: This should not be a matter for an API - in general API code and appliance code is very mixed
def _array(
    payload: Mapping[str, Any],
    name: str,
) -> tuple[Any, ...]:
    """
    Copy a non-string Sequence request field to a tuple, using an empty tuple when absent.

    Explicit None, sets, and generators are rejected; bytearray remains a
    Sequence and is not excluded by the str/bytes check. Elements are not validated.

    Example:
        >>> _array({"notes": ["first", "second"]}, "notes")
        ('first', 'second')


    :param payload: Request mapping containing the optional array field.
    :param name: Exact field key used for lookup and validation errors.
    :return: Tuple retaining element identities and input order.
    :raises CoreDispatchError: If the present value is not a non-str/non-bytes Sequence.
    """
    raw = payload.get(name, ())
    if not isinstance(raw, Sequence) or isinstance(raw, (str, bytes)):
        raise CoreDispatchError(f"`{name}` must be an array.")
    return tuple(raw)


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


def catalog_bundle_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> Any:
    """
    Retrieve the Catalog bundle rooted at one Work, Expression, Manifestation, or Item.

    The exact lowercase level selects retrieval.bundles.for_<level>. Bundle
    shape, absence, and relationship loading remain the retriever's responsibility.

    Example:
        >>> bundle = catalog_bundle_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose Catalog exposes WEMI bundle retrieval.
    :param query: Query with level and integer entity_id.
    :return: Retriever's bundle without an additional adapter projection.
    """
    payload = _payload(query)
    level = _wemi_level(payload, "level")
    entity_id = _required_int(payload, "entity_id")
    retriever = getattr(
        runtime.services.catalog.retrieval.bundles,
        f"for_{level}",
    )
    return retriever(entity_id)


# Todo: There seems to be a loooott of buisness logic in this here API
def catalog_graph_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> Any:
    """
    Request a Work-rooted graph with independently supplied descendant limits.

    Defaults are 100 Expressions, 500 Manifestations, and 1000 Items. Limits
    must be nonnegative; no additional upper cap is imposed. Explicit None
    reaches the non-None assertions rather than selecting the default. The
    retriever owns truncation and the interpretation of each limit.

    Example:
        >>> graph = catalog_graph_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing Catalog graph retrieval.
    :param query: Query with work_id and optional max_expressions, max_manifestations, and max_items.
    :return: Graph returned by retrieval.graph.for_work, unchanged.
    :raises AssertionError: If a limit is explicitly None while assertions are enabled.
    """
    payload = _payload(query)
    max_expressions = optional_int(
        payload,
        "max_expressions",
        default=100,
        minimum=0,
    )
    max_manifestations = optional_int(
        payload,
        "max_manifestations",
        default=500,
        minimum=0,
    )
    max_items = optional_int(
        payload,
        "max_items",
        default=1000,
        minimum=0,
    )
    # Todo: Assertion error needs an error message
    assert max_expressions is not None
    assert max_manifestations is not None
    assert max_items is not None
    return runtime.services.catalog.retrieval.graph.for_work(
        _required_int(payload, "work_id"),
        max_expressions=max_expressions,
        max_manifestations=max_manifestations,
        max_items=max_items,
    )


def catalog_item_summary(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Copy the Catalog's Item-summary projection into a plain dictionary.

    Example:
        >>> summary = catalog_item_summary(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime exposing Catalog retrieval projections.
    :param query: Query containing a required integer item_id.
    :return: Shallow Item summary with projection-defined fields and nested values.
    """
    return dict(
        runtime.services.catalog.retrieval.projections.item_summary(
            _required_int(_payload(query), "item_id")
        )
    )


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


def catalog_agent_resolve(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Resolve an Agent name and optional role using the Agent repository's matching policy.

    Name is required and stripped. Role is None or stringified without stripping;
    this adapter does not independently choose among ambiguous matches.

    Example:
        >>> result = catalog_agent_resolve(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose Catalog supplies the Agent repository.
    :param query: Query containing name and optional role.
    :return: Dictionary containing the repository's resolved agent value.
    """
    payload = _payload(query)
    return {
        "agent": runtime.services.catalog.repositories.agents.resolve(
            name=_required_text(payload, "name"),
            role=(None if payload.get("role") is None else str(payload.get("role"))),
        )
    }


def catalog_annotations_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List all Item annotations matching optional user and kind filters without paging.

    User IDs are None or nonnegative integers, excluding bool. Kind must
    already be str or None and is not stripped. The repository result must be
    sized as well as iterable, because count is taken from that original value.

    Example:
        >>> annotations = catalog_annotations_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying the annotations repository.
    :param query: Query with required item_id and optional user_id/kind filters.
    :return: Filter values, materialized annotations, and the repository result's count.
    :raises CoreDispatchError: If IDs or the kind field fail adapter validation.
    """
    payload = _payload(query)
    item_id = _required_int(payload, "item_id")
    user_id = optional_int(
        payload,
        "user_id",
        default=None,
        minimum=0,
    )
    kind = payload.get("kind")
    if kind is not None and not isinstance(kind, str):
        raise CoreDispatchError("`kind` must be a string or null.")
    annotations = runtime.services.catalog.repositories.annotations.list_for_item(
        item_id,
        user_id=user_id,
        kind=kind,
    )
    return {
        "item_id": item_id,
        "user_id": user_id,
        "kind": kind,
        "annotations": list(annotations),
        "count": len(annotations),
    }


def _hydrated_metadata(
    runtime: CoreRuntime,
    item_id: int,
) -> Any:
    """
    Construct a fresh WEMI hydrator over the selected read source and load one Item's metadata.

    Example:
        >>> metadata = _hydrated_metadata(runtime, 7)  # doctest: +SKIP


    :param runtime: Runtime providing the application read source used for hydration.
    :param item_id: Item identifier passed unchanged to the hydrator.
    :return: Hydrated LiuXin WEMI metadata container; loading failures propagate.
    """
    from LiuXin_alpha.catalog.retrieval.hydration import (
        LiuXinWEMIMetadataHydrator,
    )

    return LiuXinWEMIMetadataHydrator(
        runtime.services.read_source
    ).get_liuxin_wemi_metadata(item_id=item_id)


def metadata_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Hydrate Item metadata and expose its mapping with optional related and legacy fields.

    Both inclusion switches default to True and use truth-value conversion,
    not strict boolean validation. Hydration precedes projection.

    Example:
        >>> metadata = metadata_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose selected read source supplies WEMI metadata.
    :param query: Query with item_id and optional include_related/include_legacy switches.
    :return: Shallow dictionary copy of the metadata container's selected mapping.
    """
    payload = _payload(query)
    metadata = _hydrated_metadata(
        runtime,
        _required_int(payload, "item_id"),
    )
    return dict(
        metadata.to_mapping(
            include_related=boolean(payload, "include_related", True),
            include_legacy=boolean(payload, "include_legacy", True),
        )
    )


def metadata_opf_export(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Hydrate an Item and serialize its metadata to OPF bytes without writing a file.

    default_lang is passed as None or unstripped text to the serializer. Content
    remains bytes here; transport encoding belongs to the outer Core wire layer.

    Example:
        >>> opf = metadata_opf_export(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing the metadata hydration read source.
    :param query: Query with item_id and optional default_lang for OPF serialization.
    :return: Item ID and serialized OPF content; hydration/serialization errors propagate.
    """
    from LiuXin_alpha.metadata.facade import metadata_to_opf_bytes

    payload = _payload(query)
    item_id = _required_int(payload, "item_id")
    metadata = _hydrated_metadata(runtime, item_id)
    return {
        "item_id": item_id,
        "content": metadata_to_opf_bytes(
            metadata,
            default_lang=(
                None
                if payload.get("default_lang") is None
                else str(payload.get("default_lang"))
            ),
        ),
    }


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


def catalog_agent_create_person(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create a Person Agent with optional details, identifiers, languages, and notes, then reconcile.

    Data and identifier entries must be Mappings; details may also be None.
    Optional arrays default empty but reject explicit None. Language IDs use
    plain int conversion, accepting bool unlike ordinary request ID helpers.
    Notes are passed through without element validation. Required Agent readback
    and reconciliation follow the repository call outside any adapter transaction.

    Example:
        >>> receipt = catalog_agent_create_person(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the Agent repository and reconciliation services.
    :param command: Command with data and optional details, identifiers, language_ids, and notes.
    :return: Reconciled receipt with integer agent_id, required Agent readback, and kind="person".
    """
    payload = _payload(command)
    details = payload.get("details")
    if details is not None and not isinstance(details, Mapping):
        raise CoreDispatchError("`details` must be an object or null.")
    identifiers = _array(payload, "identifiers")
    if any(not isinstance(value, Mapping) for value in identifiers):
        raise CoreDispatchError("Every `identifiers` entry must be an object.")
    agent_id = runtime.services.catalog.repositories.agents.create_person(
        _mapping(payload, "data"),
        details=None if details is None else dict(details),
        identifiers=tuple(dict(value) for value in identifiers),
        language_ids=tuple(
            integer_value(value, "language_ids")
            for value in _array(payload, "language_ids")
        ),
        notes=_array(payload, "notes"),
    )
    return runtime.services.reconcile(
        {
            "agent_id": int(agent_id),
            "agent": runtime.services.catalog.repositories.agents.require(agent_id),
            "kind": "person",
        },
    )


def catalog_agent_create_organisation(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Create an Organisation Agent and optional parent relation, then read back and reconcile.

    Mapping/array handling matches Person creation, with additional synopses.
    Parent ID may be None; otherwise it rejects bool and uses int conversion.
    relation_type defaults to "imprint_of" but explicit None becomes "None";
    relation_note is None or unstripped text. Language IDs use plain int, while
    note/synopsis entries remain unvalidated by this adapter.

    Example:
        >>> receipt = catalog_agent_create_organisation(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing Agent creation, required readback, and reconciliation.
    :param command: Command with data and optional details, parent_id, relation_type, relation_note, identifiers, language_ids, notes, and synopses.
    :return: Reconciled receipt with agent_id, Agent readback, and kind="organisation"; later failures do not roll back creation here.
    """
    payload = _payload(command)
    details = payload.get("details")
    if details is not None and not isinstance(details, Mapping):
        raise CoreDispatchError("`details` must be an object or null.")
    identifiers = _array(payload, "identifiers")
    if any(not isinstance(value, Mapping) for value in identifiers):
        raise CoreDispatchError("Every `identifiers` entry must be an object.")
    agent_id = runtime.services.catalog.repositories.agents.create_organisation(
        _mapping(payload, "data"),
        details=None if details is None else dict(details),
        parent_id=(
            None
            if payload.get("parent_id") is None
            else _required_int(payload, "parent_id")
        ),
        relation_type=str(payload.get("relation_type", "imprint_of")),
        relation_note=(
            None
            if payload.get("relation_note") is None
            else str(payload.get("relation_note"))
        ),
        identifiers=tuple(dict(value) for value in identifiers),
        language_ids=tuple(
            integer_value(value, "language_ids")
            for value in _array(payload, "language_ids")
        ),
        notes=_array(payload, "notes"),
        synopses=_array(payload, "synopses"),
    )
    return runtime.services.reconcile(
        {
            "agent_id": int(agent_id),
            "agent": runtime.services.catalog.repositories.agents.require(agent_id),
            "kind": "organisation",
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


def catalog_wemi_create(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delegate creation of a WEMI stack to the semantic writer and reconcile its assigned IDs.

    Work, Expression, and Manifestation mappings are required even when work_id
    selects an existing Work. Items default empty and must be a non-string
    Sequence of Mappings. Origin is None or unstripped text. The writer owns
    atomicity; converting its returned IDs and reconciling happen afterwards.

    Example:
        >>> receipt = catalog_wemi_create(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing the Catalog's semantic WEMI writer.
    :param command: Command with work, expression, manifestation, optional items, origin, and work_id.
    :return: Reconciled integer work_id/expression_id/manifestation_id and list of integer item_ids.
    """
    payload = _payload(command)
    raw_items = payload.get("items", ())
    if not isinstance(raw_items, Sequence) or isinstance(
        raw_items,
        (str, bytes),
    ):
        raise CoreDispatchError("`items` must be an array.")
    if any(not isinstance(item, Mapping) for item in raw_items):
        raise CoreDispatchError("Every `items` entry must be an object.")
    created = runtime.services.catalog.mutations.writer.create_wemi_stack(
        work=_mapping(payload, "work"),
        expression=_mapping(payload, "expression"),
        manifestation=_mapping(payload, "manifestation"),
        items=tuple(dict(item) for item in raw_items),
        origin=(None if payload.get("origin") is None else str(payload.get("origin"))),
        work_id=(
            None
            if payload.get("work_id") is None
            else _required_int(payload, "work_id")
        ),
    )
    receipt = {
        "work_id": int(created.work_id),
        "expression_id": int(created.expression_id),
        "manifestation_id": int(created.manifestation_id),
        "item_ids": [int(value) for value in created.item_ids],
    }
    return runtime.services.reconcile(receipt)


def catalog_wemi_link(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Link two WEMI entities using semantic writer policy and reconcile its receipt.

    Levels must be exact lowercase WEMI names; legal adjacency and endpoint
    existence belong to the writer. primary requires bool or None, priority
    is None or a nonnegative integer, and origin is None or unstripped text.

    Example:
        >>> receipt = catalog_wemi_link(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying semantic relationship mutation and reconciliation.
    :param command: Command with parent_level/parent_id, child_level/child_id, and optional primary, priority, and origin.
    :return: Shallow copy of the writer's link receipt passed through service reconciliation.
    """
    payload = _payload(command)
    raw_primary = payload.get("primary")
    if raw_primary is not None and not isinstance(raw_primary, bool):
        raise CoreDispatchError("`primary` must be a boolean or null.")
    receipt = runtime.services.catalog.mutations.writer.link_wemi(
        parent_level=_wemi_level(payload, "parent_level"),
        parent_id=_required_int(payload, "parent_id"),
        child_level=_wemi_level(payload, "child_level"),
        child_id=_required_int(payload, "child_id"),
        primary=raw_primary,
        priority=optional_int(
            payload,
            "priority",
            default=None,
            minimum=0,
        ),
        origin=(None if payload.get("origin") is None else str(payload["origin"])),
    )
    return runtime.services.reconcile(dict(receipt))


def catalog_wemi_unlink(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Request semantic WEMI unlinking and reconcile the writer's unmodified outcome value.

    The adapter validates level names and integer endpoint IDs;
    relationship legality, absence, and mutation behavior belong to the writer.

    Example:
        >>> receipt = catalog_wemi_unlink(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing semantic relationship removal and reconciliation.
    :param command: Command specifying parent_level/parent_id and child_level/child_id.
    :return: Reconciled endpoint identifiers and writer result as unlinked, without boolean coercion.
    """
    payload = _payload(command)
    parent_level = _wemi_level(payload, "parent_level")
    parent_id = _required_int(payload, "parent_id")
    child_level = _wemi_level(payload, "child_level")
    child_id = _required_int(payload, "child_id")
    unlinked = runtime.services.catalog.mutations.writer.unlink_wemi(
        parent_level=parent_level,
        parent_id=parent_id,
        child_level=child_level,
        child_id=child_id,
    )
    return runtime.services.reconcile(
        {
            "parent_level": parent_level,
            "parent_id": parent_id,
            "child_level": child_level,
            "child_id": child_id,
            "unlinked": unlinked,
        },
    )


def catalog_metadata_attach(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Attach metadata through the WEMI writer and reconcile after the call returns.

    Merge/attachment policy belongs to the writer. Its return value is ignored;
    attached=True means the call returned, not that a separate readback verified
    each requested field or established that anything changed.

    Example:
        >>> receipt = catalog_metadata_attach(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing the semantic metadata writer and reconciliation.
    :param command: Command with WEMI level, entity_id, and Mapping data to attach.
    :return: Reconciled level/entity_id receipt with attached=True after successful delegation.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    entity_id = _required_int(payload, "entity_id")
    runtime.services.catalog.mutations.writer.attach_metadata(
        level=level,
        entity_id=entity_id,
        data=_mapping(payload, "data"),
    )
    return runtime.services.reconcile(
        {
            "level": level,
            "entity_id": entity_id,
            "attached": True,
        },
    )


def catalog_metadata_replace(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Replace metadata according to the WEMI writer's field policy, then reconcile.

    Replacement semantics and mutation scope belong to the writer. Its return
    value is ignored, with no field readback before reporting replaced=True.

    Example:
        >>> receipt = catalog_metadata_replace(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying semantic metadata replacement and reconciliation.
    :param command: Command with WEMI level, entity_id, and Mapping replacement data.
    :return: Reconciled level/entity_id receipt with replaced=True after the writer returns.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    entity_id = _required_int(payload, "entity_id")
    runtime.services.catalog.mutations.writer.replace_metadata(
        level=level,
        entity_id=entity_id,
        data=_mapping(payload, "data"),
    )
    return runtime.services.reconcile(
        {
            "level": level,
            "entity_id": entity_id,
            "replaced": True,
        },
    )


def catalog_metadata_merge(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Preview or apply a WEMI merge through the shared Catalog repair policy.

    Preview is read-only. Apply requires dry_run=False, the inspected state
    fingerprint and explicit conflict decisions. The writer owns the complete
    reference check, serialized transaction and durable receipt. Unsupported
    references block source deletion. Return the authoritative plan/receipt.

    Example:
        >>> receipt = catalog_metadata_merge(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose Catalog supplies the shared merge owner.
    :param command: Level, source/target IDs, decisions and preview/apply controls.
    :return: Complete preview or committed receipt, including conflicts and attribution.
    """
    payload = _payload(command)
    level = _wemi_level(payload, "level")
    source_id = _required_int(payload, "source_id")
    target_id = _required_int(payload, "target_id")
    result = runtime.services.catalog.mutations.writer.merge_entities(
        level=level,
        source_id=source_id,
        target_id=target_id,
        resolutions=payload.get("resolutions"),
        relationship_resolutions=payload.get("relationship_resolutions"),
        max_rows=payload.get("max_rows", 10000),
        dry_run=payload.get("dry_run", True),
        expected_state=payload.get("expected_state"),
    )
    return runtime.services.reconcile(result) if result["merged"] else result


def _writer_target(runtime: CoreRuntime) -> tuple[Any, bool]:
    """
    Select Core's composed field writer and report whether a cache is configured.

    Native caches use CatalogCache through CoreServices. Injected writer
    services retain their routing. Failure never triggers a Catalog retry.

    Example:
        >>> from types import SimpleNamespace
        >>> from LiuXin_alpha.core.services import CoreServices
        >>> catalog = object()
        >>> services = CoreServices(library=SimpleNamespace(database=object()), catalog=catalog)
        >>> runtime = SimpleNamespace(services=services)
        >>> target, cache_aware = _writer_target(runtime)
        >>> target is catalog, cache_aware
        (True, False)


    :param runtime: Runtime exposing cache and Catalog services.
    :return: Chosen writer facade and whether Core has a configured cache.
    """
    return runtime.services.field_writer, runtime.services.cache is not None


def catalog_field_write(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Forward a multi-value field write to the cache-aware facade or uncached Catalog.

    args must be a non-string Sequence and kwargs a Mapping. force_refresh is
    truth-tested; destination_owned passes through unchanged. Keyword collisions
    with those explicit arguments raise TypeError rather than overriding them.
    No separate service reconciliation runs: the reconciled flag records facade
    selection, not an independent refresh check.

    Example:
        >>> receipt = catalog_field_write(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the selected field writer and cache-configuration flag.
    :param command: Command with src_table, dst_column, optional args/kwargs, force_refresh, and destination_owned.
    :return: Writer result and cache configured/reconciled flags; backend failures propagate.
    """
    payload = _payload(command)
    args = payload.get("args", ())
    kwargs = payload.get("kwargs", {})
    if not isinstance(args, Sequence) or isinstance(args, (str, bytes)):
        raise CoreDispatchError("`args` must be an array.")
    if not isinstance(kwargs, Mapping):
        raise CoreDispatchError("`kwargs` must be an object.")
    target, cache_aware = _writer_target(runtime)
    result = target.write(
        _required_text(payload, "src_table"),
        _required_text(payload, "dst_column"),
        *tuple(args),
        force_refresh=boolean(payload, "force_refresh", False),
        destination_owned=payload.get("destination_owned"),
        **dict(kwargs),
    )
    return {
        "result": result,
        "cache": {
            "configured": runtime.services.cache is not None,
            "reconciled": cache_aware,
        },
    }


def catalog_field_write_one(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Forward one source/destination field pair to the selected cache-aware or Catalog writer.

    dst_value must be present but may be None. src_id is passed through and
    defaults to None here despite its required public metadata declaration.
    kwargs must be a Mapping; collisions with explicit writer keywords raise.
    Cache flags describe selected routing, with no separate reconciliation call.

    Example:
        >>> receipt = catalog_field_write_one(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the selected field-write facade.
    :param command: Command with src_table, dst_column, dst_value, and optional src_id, kwargs, force_refresh, and destination_owned.
    :return: write_one result and cache configured/reconciled routing flags.
    :raises CoreDispatchError: If dst_value is absent or request text/kwargs validation fails.
    """
    payload = _payload(command)
    if "dst_value" not in payload:
        raise CoreDispatchError("`dst_value` is required.")
    kwargs = payload.get("kwargs", {})
    if not isinstance(kwargs, Mapping):
        raise CoreDispatchError("`kwargs` must be an object.")
    target, cache_aware = _writer_target(runtime)
    result = target.write_one(
        _required_text(payload, "src_table"),
        _required_text(payload, "dst_column"),
        payload.get("src_id"),
        payload.get("dst_value"),
        force_refresh=boolean(payload, "force_refresh", False),
        destination_owned=payload.get("destination_owned"),
        **dict(kwargs),
    )
    return {
        "result": result,
        "cache": {
            "configured": runtime.services.cache is not None,
            "reconciled": cache_aware,
        },
    }
