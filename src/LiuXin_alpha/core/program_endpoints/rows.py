"""
Declare Core routes for schemas, rows, relations and administrative row writes.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.rows``,
``program_services.row_queries`` and ``program_services.row_admin``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import RowHandlers


def install_queries(api: RowHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """
    Install the schema, row, relation and delete-impact read routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        6


    :param api: Facade supplying the schema, row, relation and administrative row query handlers bound below.
    :param runtime: Registrar receiving these 6 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "schema.tables",
        api.schema_tables,
        summary="List readable tables and their transport-safe schema.",
        tags=("schema", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "schema.table",
        api.schema_table,
        summary="Describe one readable table.",
        payload_fields=(field("table", required=True, field_type="string"),),
        tags=("schema", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "rows.get",
        api.rows_get,
        summary="Read one row through Core's selected read source.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("rows", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "rows.query",
        api.rows_query,
        summary="Execute a structured, paginated row query.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("predicates", field_type="array"),
            field("relation", field_type="object"),
            field("text", field_type="string"),
            field("text_fields", field_type="array"),
            field("sort", field_type="array"),
            field("projection", field_type="array"),
            field("offset", field_type="integer"),
            field("limit", field_type="integer|null"),
        ),
        tags=("rows", "read", "cache"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "relations.list",
        api.relations_list,
        summary="Read rows related to one source row.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("related_table", required=True, field_type="string"),
            field("type_filter", field_type="string|null"),
            field("include_link_rows", field_type="boolean"),
        ),
        tags=("relations", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )
    query(
        "admin.row.delete-impact",
        api.admin_row_delete_impact,
        summary="Describe the impact of an explicit administrative row delete.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("sample_limit", field_type="integer"),
        ),
        tags=("admin", "rows", "read"),
        remote_capabilities=("admin",),
    )


def install_commands(api: RowHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """
    Install the administrative row and relation write routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        5


    :param api: Facade supplying the schema, row, relation and administrative row command handlers bound below.
    :param runtime: Registrar receiving these 5 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    command(
        "admin.row.create",
        api.admin_row_create,
        summary="Explicitly create a raw row for administrative tooling.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("values", required=True, field_type="object"),
        ),
        tags=("admin", "rows", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "admin.row.update",
        api.admin_row_update,
        summary="Explicitly update raw row fields for administrative tooling.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("updates", required=True, field_type="object"),
        ),
        tags=("admin", "rows", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "admin.row.delete",
        api.admin_row_delete,
        summary="Explicitly delete a raw row for administrative tooling.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
        ),
        tags=("admin", "rows", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "admin.relation.link",
        api.admin_relation_link,
        summary="Explicitly create a raw relationship for administrative tooling.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("related_table", required=True, field_type="string"),
            field("related_row_id", required=True, field_type="integer"),
            field("priority", field_type="integer|null"),
            field("type", field_type="string|null"),
            field("extra", field_type="object"),
        ),
        tags=("admin", "relations", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "admin.relation.unlink",
        api.admin_relation_unlink,
        summary="Explicitly remove a raw relationship for administrative tooling.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("row_id", required=True, field_type="integer"),
            field("related_table", required=True, field_type="string"),
            field("related_row_id", required=True, field_type="integer"),
        ),
        tags=("admin", "relations", "write"),
        remote_capabilities=("admin",),
    )
