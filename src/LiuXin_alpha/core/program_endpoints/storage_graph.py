"""
Declare Core routes for the storage graph's resources, assets and placement policies.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.storage_resources`` and
``program_services.storage_policies``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import StorageGraphHandlers


def install_queries(
    api: StorageGraphHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the storage-graph resource, asset and policy read routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        7


    :param api: Facade supplying the storage-graph resource, asset and policy query handlers bound below.
    :param runtime: Registrar receiving these 7 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "storage.resources.describe",
        api.storage_resources_describe,
        summary="Describe the closed managed-storage resource registry.",
        tags=("storage", "assets", "schema"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.resource.list",
        api.storage_resource_list,
        summary="List one managed-storage resource type.",
        payload_fields=(
            field("resource", required=True, field_type="string"),
            field("where", field_type="object"),
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
        ),
        tags=("storage", "assets", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.resource.get",
        api.storage_resource_get,
        summary="Read one managed-storage resource.",
        payload_fields=(
            field("resource", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
        ),
        tags=("storage", "assets", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.asset.get",
        api.storage_asset_get,
        summary="Read one asset with replicas, item links, and policy status.",
        payload_fields=(field("asset_id", required=True, field_type="integer"),),
        tags=("storage", "assets", "replicas", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.policy.assess",
        api.storage_policy_assess,
        summary="Assess one asset against its replication and backup policies.",
        payload_fields=(field("asset_id", required=True, field_type="integer"),),
        tags=("storage", "policies", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.policy.plan",
        api.storage_policy_plan,
        summary="Plan additional store placements needed by one asset.",
        payload_fields=(field("asset_id", required=True, field_type="integer"),),
        tags=("storage", "policies", "planning", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.policy.violations",
        api.storage_policy_violations,
        summary="List assets below replication or backup policy minimums.",
        payload_fields=(
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
        ),
        tags=("storage", "policies", "read"),
        remote_capabilities=("admin",),
    )


def install_commands(
    api: StorageGraphHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the storage-graph resource and asset-policy write routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        4


    :param api: Facade supplying the storage-graph resource, asset and policy command handlers bound below.
    :param runtime: Registrar receiving these 4 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    command(
        "storage.resource.create",
        api.storage_resource_create,
        summary="Create one managed-storage resource.",
        payload_fields=(
            field("resource", required=True, field_type="string"),
            field("values", required=True, field_type="object"),
        ),
        tags=("storage", "assets", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.resource.update",
        api.storage_resource_update,
        summary="Update one managed-storage resource.",
        payload_fields=(
            field("resource", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
            field("values", required=True, field_type="object"),
            field("if_revision", field_type="string|null"),
        ),
        tags=("storage", "assets", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.resource.delete",
        api.storage_resource_delete,
        summary="Delete one mutable managed-storage resource.",
        payload_fields=(
            field("resource", required=True, field_type="string"),
            field("id", required=True, field_type="integer"),
            field("if_revision", field_type="string|null"),
        ),
        tags=("storage", "assets", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.asset.policies.set",
        api.storage_asset_policies_set,
        summary="Assign replication and backup policies to one asset.",
        payload_fields=(
            field("asset_id", required=True, field_type="integer"),
            field("replication_policy_id", field_type="integer|null"),
            field("backup_policy_id", field_type="integer|null"),
            field("if_revision", field_type="string|null"),
        ),
        tags=("storage", "assets", "policies", "write"),
        remote_capabilities=("admin",),
    )
