"""
Declare Core routes for Catalog entities, WEMI stacks and hydrated metadata.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.catalog_entities``,
``program_services.catalog_graph`` and ``program_services.catalog_writes``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import CatalogEntityHandlers


def install_queries(
    api: CatalogEntityHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the Catalog entity, graph, match and metadata read routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        10


    :param api: Facade supplying the Catalog entity, WEMI and metadata query handlers bound below.
    :param runtime: Registrar receiving these 10 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "catalog.entity.get",
        api.catalog_entity_get,
        summary="Read one semantic Catalog entity.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
        ),
        tags=("catalog", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.entity.list",
        api.catalog_entity_list,
        summary="Read a stable page from one Catalog repository.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
        ),
        tags=("catalog", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.bundle.get",
        api.catalog_bundle_get,
        summary="Read a coherent Catalog WEMI path.",
        payload_fields=(
            field("level", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
        ),
        tags=("catalog", "metadata", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.graph.get",
        api.catalog_graph_get,
        summary="Read a bounded full descendant graph for one Work.",
        payload_fields=(
            field("work_id", required=True, field_type="integer"),
            field("max_expressions", field_type="integer"),
            field("max_manifestations", field_type="integer"),
            field("max_items", field_type="integer"),
        ),
        tags=("catalog", "wemi", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.item.summary",
        api.catalog_item_summary,
        summary="Read a compact display-neutral Catalog Item summary.",
        payload_fields=(field("item_id", required=True, field_type="integer"),),
        tags=("catalog", "metadata", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.match",
        api.catalog_match,
        summary="Return an explained Catalog match decision.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("candidate", required=True, field_type="object"),
            field("source", field_type="string|null"),
            field("hints", field_type="object"),
            field("parent_id", field_type="integer"),
        ),
        tags=("catalog", "matching", "read"),
        remote_capabilities=("read",),
        by_reader="searches",
    )
    query(
        "catalog.agent.resolve",
        api.catalog_agent_resolve,
        summary="Resolve an Agent by name and optional role.",
        payload_fields=(
            field("name", required=True, field_type="string"),
            field("role", field_type="string|null"),
        ),
        tags=("catalog", "agents", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "catalog.annotations.list",
        api.catalog_annotations_list,
        summary="List Item-scoped Annotations with optional filters.",
        payload_fields=(
            field("item_id", required=True, field_type="integer"),
            field("user_id", field_type="integer|null"),
            field("kind", field_type="string|null"),
        ),
        tags=("catalog", "annotations", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "metadata.get",
        api.metadata_get,
        summary="Hydrate one item-centred WEMI metadata mapping.",
        payload_fields=(
            field("item_id", required=True, field_type="integer"),
            field("include_related", field_type="boolean"),
            field("include_legacy", field_type="boolean"),
        ),
        tags=("metadata", "read", "cache"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "metadata.opf.export",
        api.metadata_opf_export,
        summary="Hydrate one Item and export OPF as a wire-encoded byte value.",
        payload_fields=(
            field("item_id", required=True, field_type="integer"),
            field("default_lang", field_type="string|null"),
        ),
        tags=("metadata", "opf", "read", "cache"),
        remote_capabilities=("read",),
        by_reader="pages",
    )


def install_commands(
    api: CatalogEntityHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the Catalog entity, agent, WEMI, metadata and field write routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        14


    :param api: Facade supplying the Catalog entity, WEMI and metadata command handlers bound below.
    :param runtime: Registrar receiving these 14 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    # Todo: Explanations as to what these are and do - think I understand, but be good to check
    command(
        "catalog.entity.create",
        api.catalog_entity_create,
        summary="Create one entity through a Catalog repository.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("data", required=True, field_type="object"),
        ),
        tags=("catalog", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.entity.match-or-create",
        api.catalog_entity_match_or_create,
        summary="Resolve or create one Catalog entity under matching policy.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("candidate", required=True, field_type="object"),
            field("source", field_type="string|null"),
            field("hints", field_type="object"),
            field("parent_id", field_type="integer"),
        ),
        tags=("catalog", "matching", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.agent.create-person",
        api.catalog_agent_create_person,
        summary="Atomically create a person Agent and sidecar metadata.",
        payload_fields=(
            field("data", required=True, field_type="object"),
            field("details", field_type="object"),
            field("identifiers", field_type="array"),
            field("language_ids", field_type="array"),
            field("notes", field_type="array"),
        ),
        tags=("catalog", "agents", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.agent.create-organisation",
        api.catalog_agent_create_organisation,
        summary="Atomically create an organisation Agent and sidecar metadata.",
        payload_fields=(
            field("data", required=True, field_type="object"),
            field("details", field_type="object"),
            field("parent_id", field_type="integer|null"),
            field("relation_type", field_type="string"),
            field("relation_note", field_type="string|null"),
            field("identifiers", field_type="array"),
            field("language_ids", field_type="array"),
            field("notes", field_type="array"),
            field("synopses", field_type="array"),
        ),
        tags=("catalog", "agents", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.entity.update",
        api.catalog_entity_update,
        summary="Update one entity through a Catalog repository.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
            field("data", required=True, field_type="object"),
        ),
        tags=("catalog", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.entity.delete",
        api.catalog_entity_delete,
        summary="Delete one entity through a Catalog repository.",
        payload_fields=(
            field("repository", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
            field("detach", field_type="boolean"),
        ),
        tags=("catalog", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.wemi.create",
        api.catalog_wemi_create,
        summary="Atomically create and link one WEMI path.",
        payload_fields=(
            field("work", required=True, field_type="object"),
            field("expression", required=True, field_type="object"),
            field("manifestation", required=True, field_type="object"),
            field("items", field_type="array"),
            field("origin", field_type="string|null"),
            field("work_id", field_type="integer|null"),
        ),
        tags=("catalog", "wemi", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.wemi.link",
        api.catalog_wemi_link,
        summary="Link two existing adjacent WEMI entities.",
        payload_fields=(
            field("parent_level", required=True, field_type="string"),
            field("parent_id", required=True, field_type="integer"),
            field("child_level", required=True, field_type="string"),
            field("child_id", required=True, field_type="integer"),
            field("primary", field_type="boolean|null"),
            field("priority", field_type="integer|null"),
            field("origin", field_type="string|null"),
        ),
        tags=("catalog", "wemi", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.wemi.unlink",
        api.catalog_wemi_unlink,
        summary="Unlink two existing adjacent WEMI entities.",
        payload_fields=(
            field("parent_level", required=True, field_type="string"),
            field("parent_id", required=True, field_type="integer"),
            field("child_level", required=True, field_type="string"),
            field("child_id", required=True, field_type="integer"),
        ),
        tags=("catalog", "wemi", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.metadata.attach",
        api.catalog_metadata_attach,
        summary="Atomically attach structured metadata to a WEMI entity.",
        payload_fields=(
            field("level", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
            field("data", required=True, field_type="object"),
        ),
        tags=("catalog", "metadata", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.metadata.replace",
        api.catalog_metadata_replace,
        summary="Atomically replace selected semantic metadata groups.",
        payload_fields=(
            field("level", required=True, field_type="string"),
            field("entity_id", required=True, field_type="integer"),
            field("data", required=True, field_type="object"),
        ),
        tags=("catalog", "metadata", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.metadata.merge",
        api.catalog_metadata_merge,
        summary="Preview or explicitly apply one WEMI merge with an audit receipt.",
        payload_fields=(
            field("level", required=True, field_type="string"),
            field("source_id", required=True, field_type="integer"),
            field("target_id", required=True, field_type="integer"),
            field("resolutions", field_type="object"),
            field("relationship_resolutions", field_type="object"),
            field("max_rows", field_type="integer"),
            field("dry_run", field_type="boolean"),
            field("expected_state", field_type="string"),
        ),
        tags=("catalog", "metadata", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.field.write",
        api.catalog_field_write,
        summary="Apply a normalized Catalog field update, cache-aware when configured.",
        payload_fields=(
            field("src_table", required=True, field_type="string"),
            field("dst_column", required=True, field_type="string"),
            field("args", field_type="array"),
            field("kwargs", field_type="object"),
            field("force_refresh", field_type="boolean"),
            field("destination_owned", field_type="boolean|null"),
        ),
        tags=("catalog", "cache", "write"),
        remote_capabilities=("write",),
    )
    command(
        "catalog.field.write-one",
        api.catalog_field_write_one,
        summary="Apply one normalized Catalog field instruction, cache-aware when configured.",
        payload_fields=(
            field("src_table", required=True, field_type="string"),
            field("dst_column", required=True, field_type="string"),
            field("src_id", required=True),
            field("dst_value", required=True),
            field("kwargs", field_type="object"),
            field("force_refresh", field_type="boolean"),
            field("destination_owned", field_type="boolean|null"),
        ),
        tags=("catalog", "cache", "write"),
        remote_capabilities=("write",),
    )
