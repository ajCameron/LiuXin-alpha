"""
Declare the closed registry of managed-storage resources that Core exposes as rows.

Each public resource name maps to a table, identity column, field prefix and
mutability category, so requests never name arbitrary tables. The helpers here
resolve a request's resource, require the portable macros and shape a row as a
resource record, for ``storage_resources`` and ``storage_policies``.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

import dataclasses
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import required_text as _required_text

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


@dataclasses.dataclass(frozen=True, slots=True)
class ResourceSpec:
    """
    Map one public storage-resource name to its table, identity column, field prefix, and mutability category.

    The frozen record validates none of its fields. writable is enforced by the
    generic create/update/delete handlers, not a database permission or global
    prohibition on writes to workflow-owned tables.

    Example:
        >>> spec = ResourceSpec("asset", "digital_assets", "digital_asset_id", "digital_asset_", "asset")
        >>> spec.writable, spec.id_column
        (True, 'digital_asset_id')
    """

    name: str
    table: str
    id_column: str
    prefix: str
    kind: str
    writable: bool = True


RESOURCE_SPECS = tuple(
    ResourceSpec(*values)
    for values in (
        (
            "asset",
            "digital_assets",
            "digital_asset_id",
            "digital_asset_",
            "asset",
            False,
        ),
        (
            "composite",
            "composite_digital_assets",
            "composite_digital_asset_id",
            "composite_digital_asset_",
            "asset",
            True,
        ),
        (
            "replica",
            "asset_replicas",
            "asset_replica_id",
            "asset_replica_",
            "replica",
            False,
        ),
        (
            "asset-item-link",
            "digital_asset_item_links",
            "digital_asset_item_link_id",
            "digital_asset_item_link_",
            "relationship",
            True,
        ),
        (
            "composite-item-link",
            "composite_digital_asset_item_links",
            "composite_digital_asset_item_link_id",
            "composite_digital_asset_item_link_",
            "relationship",
            True,
        ),
        (
            "composite-member-link",
            "composite_digital_asset_digital_asset_links",
            "composite_digital_asset_digital_asset_link_id",
            "composite_digital_asset_digital_asset_link_",
            "relationship",
            False,
        ),
        (
            "replication-policy",
            "replication_policies",
            "replication_policy_id",
            "replication_policy_",
            "policy",
            True,
        ),
        (
            "backup-policy",
            "backup_policies",
            "backup_policy_id",
            "backup_policy_",
            "policy",
            True,
        ),
        (
            "backup-workflow",
            "backup_workflows",
            "backup_workflow_id",
            "backup_workflow_",
            "workflow",
            True,
        ),
        (
            "backup-workflow-source",
            "backup_workflow_sources",
            "backup_workflow_source_id",
            "backup_workflow_source_",
            "workflow",
            True,
        ),
        (
            "backup-workflow-state",
            "backup_workflow_state",
            "backup_workflow_state_id",
            "backup_workflow_state_",
            "workflow-state",
            False,
        ),
        (
            "backup-workflow-output",
            "backup_workflow_outputs",
            "backup_workflow_output_id",
            "backup_workflow_output_",
            "workflow-state",
            False,
        ),
        (
            "backup-presence",
            "backup_presence_links",
            "backup_presence_link_id",
            "backup_presence_link_",
            "workflow-state",
            False,
        ),
    )
)


RESOURCES = {spec.name: spec for spec in RESOURCE_SPECS}


def resource_spec(payload: Mapping[str, Any]) -> ResourceSpec:
    """
    Resolve a stripped, lowercased public resource name in the closed registry.

    Hyphens remain significant; underscore aliases and arbitrary table names are
    not inferred. The returned specification is shared with the registry.

    Example:
        >>> resource_spec({"resource": " BACKUP-POLICY "}).table
        'backup_policies'


    :param payload: Request mapping with required resource text.
    :return: Registered immutable resource specification.
    :raises CoreDispatchError: For missing resource text or an unknown token, with available names in the latter's details.
    """
    resource = _required_text(payload, "resource").lower()
    try:
        return RESOURCES[resource]
    except KeyError as exc:
        raise CoreDispatchError(
            f"Unknown storage resource `{resource}`.",
            code="unknown_storage_resource",
            details={"resource": resource, "available": sorted(RESOURCES)},
        ) from exc


def storage_macros(runtime: CoreRuntime) -> Any:
    """
    Require the full five-method portable persistence surface, including writers even for read handlers.

    Checks get_row, get_rows, insert_row, update_row, and delete_row for callability;
    no signatures or table capabilities are validated and no method runs here.

    Example:
        >>> from types import SimpleNamespace
        >>> from unittest.mock import Mock
        >>> macros = Mock()
        >>> storage_macros(SimpleNamespace(database=SimpleNamespace(macros=macros))) is macros
        True


    :param runtime: Runtime whose database may expose the portable macro owner.
    :return: Existing macro owner after all required callable checks pass.
    :raises CoreDispatchError: With capability_unavailable if the owner or any required method is absent/noncallable.
    """
    macros = getattr(runtime.database, "macros", None)
    required = ("get_row", "get_rows", "insert_row", "update_row", "delete_row")
    if macros is None or any(
        not callable(getattr(macros, name, None)) for name in required
    ):
        raise CoreDispatchError(
            "The local database does not provide portable storage persistence.",
            code="capability_unavailable",
            details={"area": "storage", "operation": "resource persistence"},
        )
    return macros


def resource_record(spec: ResourceSpec, row: Mapping[str, Any]) -> dict[str, Any]:
    """
    Expose a row as resource/id/values, removing the physical identity and resource prefix from values keys.

    Unprefixed fields remain unchanged. Colliding public keys overwrite earlier
    entries in row iteration order; nested values retain backend-native objects.

    Example:
        >>> resource_record(RESOURCES["asset"], {"digital_asset_id": 7, "digital_asset_size_bytes": 4})
        {'resource': 'asset', 'id': 7, 'values': {'size_bytes': 4}}


    :param spec: Resource label, physical ID column, and removable field prefix.
    :param row: Row mapping with string keys; it is copied shallowly before projection.
    :return: New resource record with id=None if the physical identity key was absent.
    """
    raw = dict(row)
    values: dict[str, Any] = {}
    for key, value in raw.items():
        if key == spec.id_column:
            continue
        if key.startswith(spec.prefix):
            values[key[len(spec.prefix) :]] = value
        else:
            values[key] = value
    return {
        "resource": spec.name,
        "id": raw.get(spec.id_column),
        "values": values,
    }
