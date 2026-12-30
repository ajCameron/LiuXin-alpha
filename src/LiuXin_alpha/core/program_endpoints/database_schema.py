"""
Declare Core routes for database administration, column/link semantics, preferences, and custom fields.

Query and command installation are separate, sequential registration operations.
Field declarations describe the transport interface without enforcing request
values, backend capabilities, migration safety, or transactional behavior.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import DatabaseSchemaHandlers


def install_queries(
    api: DatabaseSchemaHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install ten database, migration, schema-policy, preference, and custom-column inspection routes.

    Identity/summary/telemetry and migration status/plan use field-free declarations;
    policy and preference lookups advertise their selectors. No database calls or
    migration planning run here, and the provider does not install the separate
    schema table/identity routes owned by other Core APIs.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        10


    :param api: Provider whose database/schema/preferences/custom-field query methods are bound for dispatch.
    :param runtime: Registrar receiving these ten ordered bindings and explicit introspection metadata.
    :return: None after installation, or a propagated lookup/registration error with earlier bindings left in place.
    """

    query = runtime.register_query_handler

    query(
        "database.info",
        api.database_info,
        summary="Return transport-safe database identity and configuration.",
        tags=("database", "read"),
        remote_capabilities=("read",),
    )

    query(
        "database.summary",
        api.database_summary,
        summary="Return table categories and row counts.",
        tags=("database", "schema", "read"),
        remote_capabilities=("read",),
        by_reader="searches",
    )

    query(
        "database.telemetry",
        api.database_telemetry,
        summary="Return database write and dirty-record telemetry.",
        tags=("database", "telemetry", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "database.migrations.status",
        api.database_migrations_status,
        summary="Report additive storage and normalized-identity migration state.",
        tags=("database", "migrations", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "database.migrations.plan",
        api.database_migrations_plan,
        summary="Plan idempotent database migrations without applying them.",
        tags=("database", "migrations", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "schema.column",
        api.schema_column,
        summary="Return semantic and writer policy for one column.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("column", required=True, field_type="string"),
        ),
        tags=("schema", "policy", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )

    query(
        "schema.link",
        api.schema_link,
        summary="Return declared capabilities for a table relation.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("related_table", required=True, field_type="string"),
        ),
        tags=("schema", "relations", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )

    query(
        "preferences.list",
        api.preferences_list,
        summary="List application or library preferences.",
        payload_fields=(
            field("scope", field_type="string"),
            field("contribution", field_type="string"),
            field("instance", field_type="string|null"),
            field("profile", field_type="string|null"),
        ),
        tags=("preferences", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "preferences.get",
        api.preferences_get,
        summary="Read one application or library preference.",
        payload_fields=(
            field("key", required=True, field_type="string"),
            field("scope", field_type="string"),
            field("contribution", field_type="string"),
            field("instance", field_type="string|null"),
            field("profile", field_type="string|null"),
            field("expected_revision", field_type="string|null"),
            field("default"),
        ),
        tags=("preferences", "read"),
        remote_capabilities=("admin",),
    )

    query(
        "custom-fields.list",
        api.custom_fields_list,
        summary="List custom-column definitions.",
        tags=("schema", "custom-fields", "read"),
        remote_capabilities=("read",),
        by_reader="pages",
    )


def install_commands(
    api: DatabaseSchemaHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install nine backup/vacuum/migration, column-policy, preference, and custom-field mutation routes.

    Optional backup verification and custom-field selectors are advertised without
    performing validation or writes. Confirmation, backend availability, and
    post-write refresh/error behavior are handler concerns; installing a route
    is not evidence that the underlying operation can succeed.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        9


    :param api: Provider supplying administrative, schema-policy, preference, and custom-column command methods.
    :param runtime: Registrar accepting nine command bindings with summaries, field declarations, and tags.
    :return: None after all bindings are registered; later failure does not trigger rollback of earlier registrations.
    """

    command = runtime.register_command_handler

    command(
        "database.backup",
        api.database_backup,
        summary="Create a database backup using the configured driver.",
        payload_fields=(
            field("output_path", field_type="string|null"),
            field("verify", field_type="boolean"),
        ),
        tags=("database", "backup", "write"),
        remote_capabilities=("admin",),
        requirements=("Requires backup support from the selected database driver.",),
    )

    command(
        "database.vacuum",
        api.database_vacuum,
        summary="Vacuum or compact the configured database.",
        tags=("database", "maintenance", "write"),
        remote_capabilities=("admin",),
        requirements=(
            "Requires vacuum/compaction support from the selected database driver.",
        ),
    )

    command(
        "database.migrations.apply",
        api.database_migrations_apply,
        summary="Apply known additive migrations and normalized identities.",
        tags=("database", "migrations", "maintenance", "write"),
        remote_capabilities=("admin",),
    )

    command(
        "schema.column.update",
        api.schema_column_update,
        summary="Update semantic and writer policy for one column.",
        payload_fields=(
            field("table", required=True, field_type="string"),
            field("column", required=True, field_type="string"),
            field("policy", required=True, field_type="object"),
        ),
        tags=("schema", "policy", "write"),
        remote_capabilities=("admin",),
    )

    command(
        "preferences.set",
        api.preferences_set,
        summary="Set one application or library preference.",
        payload_fields=(
            field("key", required=True, field_type="string"),
            field("value", required=True),
            field("scope", field_type="string"),
            field("contribution", field_type="string"),
            field("instance", field_type="string|null"),
            field("profile", field_type="string|null"),
            field("expected_revision", field_type="string|null"),
        ),
        tags=("preferences", "write"),
        remote_capabilities=("execute",),
    )

    command(
        "preferences.delete",
        api.preferences_delete,
        summary="Delete one application or library preference.",
        payload_fields=(
            field("key", required=True, field_type="string"),
            field("scope", field_type="string"),
            field("contribution", field_type="string"),
            field("instance", field_type="string|null"),
            field("profile", field_type="string|null"),
            field("expected_revision", field_type="string|null"),
        ),
        tags=("preferences", "write"),
        remote_capabilities=("execute",),
    )

    command(
        "custom-fields.create",
        api.custom_fields_create,
        summary="Create a custom column.",
        payload_fields=(
            field("name", required=True, field_type="string"),
            field("datatype", field_type="string"),
            field("is_multiple", field_type="boolean"),
            field("label", field_type="string|null"),
            field("editable", field_type="boolean"),
            field("display", field_type="object|null"),
            field("table", field_type="string"),
            field("make_category", field_type="boolean|null"),
        ),
        tags=("schema", "custom-fields", "write"),
        remote_capabilities=("admin",),
    )

    command(
        "custom-fields.update",
        api.custom_fields_update,
        summary="Update one custom-column definition.",
        payload_fields=(
            field("num", required=True, field_type="integer"),
            field("changes", required=True, field_type="object"),
        ),
        tags=("schema", "custom-fields", "write"),
        remote_capabilities=("admin",),
    )

    command(
        "custom-fields.delete",
        api.custom_fields_delete,
        summary="Mark one custom column for deletion.",
        payload_fields=(
            field("num", field_type="integer"),
            field("label", field_type="string"),
        ),
        tags=("schema", "custom-fields", "write"),
        remote_capabilities=("admin",),
    )
