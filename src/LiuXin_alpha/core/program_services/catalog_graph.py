"""
Read composed Catalog records for Core.

The handlers return bundles, WEMI graphs, item summaries, resolved agents,
annotations and hydrated metadata, including an OPF export. Metadata reads
hydrate through the configured read source. Request shapes are declared by the
``catalog_entities`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean, optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.payloads import wemi_level as _wemi_level
from LiuXin_alpha.core.program_services.payloads import _payload

if TYPE_CHECKING:
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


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
