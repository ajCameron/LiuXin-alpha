"""
Declare Core routes for normalized database identities and parent-linked trees.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.schema_identities`` and
``program_services.trees``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import DatabaseSemanticsHandlers


def install_queries(
    api: DatabaseSemanticsHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the normalized-identity and tree read routes, identities first.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        10


    :param api: Facade supplying the normalized-identity and tree query handlers bound below.
    :param runtime: Registrar receiving these 10 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "schema.identities.list",
        api.schema_identities_list,
        summary="List normalized row-identity declarations.",
        tags=("schema", "identity", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "schema.identity.get",
        api.schema_identity_get,
        summary="Return one normalized row-identity declaration.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("value_column", required=True, field_type="string"),
        ),
        tags=("schema", "identity", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "schema.identity.derive",
        api.schema_identity_derive,
        summary="Derive a normalized identity value using schema policy.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("value_column", required=True, field_type="string"),
            field("value", required=True),
        ),
        tags=("schema", "identity", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "schema.identity.resolve",
        api.schema_identity_resolve,
        summary="Resolve a display value to its canonical stored identity.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("value_column", required=True, field_type="string"),
            field("value", required=True),
            field("scope_values", field_type="object|null"),
            field("id_column", field_type="string|null"),
        ),
        tags=("schema", "identity", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "schema.identities.audit",
        api.schema_identities_audit,
        summary="Audit normalized identities without changing the database.",
        tags=("schema", "identity", "maintenance", "read"),
        remote_capabilities=("read",),
        by_reader="searches",
    )
    query(
        "tree.root",
        api.tree_root,
        summary="Return the root of the tree containing one row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("database", "tree", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "tree.children",
        api.tree_children,
        summary="Return immediate children of one tree row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("database", "tree", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "tree.lineage",
        api.tree_lineage,
        summary="Return the root-to-row lineage for one tree row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("database", "tree", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "tree.walk",
        api.tree_walk,
        summary="Walk every descendant rooted at one tree row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("database", "tree", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "tree.search",
        api.tree_search,
        summary="Return requested row IDs found beneath one tree row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("row_ids", required=True, field_type="array"),
        ),
        tags=("database", "tree", "read"),
        remote_capabilities=("read",),
        by_reader="searches",
    )


def install_commands(
    api: DatabaseSemanticsHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the identity migration and tree nest and delete routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        3


    :param api: Facade supplying the normalized-identity and tree command handlers bound below.
    :param runtime: Registrar receiving these 3 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    command(
        "schema.identities.migrate",
        api.schema_identities_migrate,
        summary="Install, backfill, and index normalized identities.",
        tags=("schema", "identity", "maintenance", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "tree.nest",
        api.tree_nest,
        summary="Move rows beneath one parent in a declared tree.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("parent_id", required=True, field_type="integer"),
            field("child_ids", required=True, field_type="array"),
        ),
        tags=("database", "tree", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "tree.delete",
        api.tree_delete,
        summary="Delete one tree and all descendants after explicit confirmation.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("confirm", required=True, field_type="boolean"),
        ),
        tags=("database", "tree", "write", "destructive"),
        remote_capabilities=("admin",),
    )
