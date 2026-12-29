"""
Combine durable Store configuration, manager registrations, live observations, and replica accounting for Core status.

Inventory loading, per-Store presentation, and overall health aggregation are
separate stages; malformed durable rows remain visible in the result.
Sources are sampled independently rather than in an atomic snapshot. Durable
configuration wins in the presentation without reloading the manager, and missing
observations remain distinct from explicit unavailability. Byte accounting uses
declared Asset sizes, not backend disk usage or newly verified content lengths.
Problems are counted in full, but only the first of each kind are listed, as a
library can have one for every file.
"""

from __future__ import annotations

from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any
from uuid import UUID

from LiuXin_alpha.core.dispatch import OutsideLock
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean
from LiuXin_alpha.core.program_services.payloads import _optional_int, _payload, plain
from LiuXin_alpha.storage import api as storage_api
from LiuXin_alpha.storage.utils.store_configuration import store_configuration_from_row

if TYPE_CHECKING:
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


@dataclass(frozen=True)
class _StoreInventory:
    """
    Hold the merged configuration view, canonical row hints, invalid-row diagnostics, and observed row count.

    configurations includes manager entries overlaid by successfully parsed durable
    rows. persisted keeps the last valid row's ID/online-status hints per UUID;
    invalid_rows retains parse failures and row_count counts all enumerated rows,
    including duplicates. Frozen attributes do not make the contained dicts/lists immutable.

    Example:
        >>> _StoreInventory({}, {}, [], 0).row_count
        0
    """

    configurations: dict[UUID, storage_api.StoreConfiguration]
    persisted: dict[UUID, dict[str, Any]]
    invalid_rows: list[dict[str, Any]]
    row_count: int


def _load_store_inventory(
    runtime: CoreRuntime,
    manager_configurations: Mapping[UUID, storage_api.StoreConfiguration],
) -> _StoreInventory:
    """
    Overlay parsed durable Store rows onto copied manager configurations and retain invalid-row diagnostics.

    Table-enumeration errors suppress canonical loading; Store row reads and plain
    projection errors propagate. Row configuration parsing errors are collected,
    leaving prior configurations intact. Later valid rows replace earlier values
    for the same UUID, while row_count includes all rows. Store IDs use int(str(...))
    with None on type/value failures; persisted online status is stripped/casefolded.
    This builds a presentation view without registering or updating live Stores.

    Example:
        >>> inventory = _load_store_inventory(runtime, {})  # doctest: +SKIP


    :param runtime: Runtime providing database table enumeration and canonical stores rows.
    :param manager_configurations: UUID-keyed manager view shallow-copied before durable overlays.
    :return: _StoreInventory with merged configurations, last-valid-row hints, parse failures, and source row count.
    """
    configurations = dict(manager_configurations)
    persisted: dict[UUID, dict[str, Any]] = {}
    invalid_store_rows: list[dict[str, Any]] = []
    database_store_rows = 0

    try:
        has_store_table = "stores" in {
            str(table) for table in runtime.database.get_tables()
        }
    except Exception:
        has_store_table = False
    if has_store_table:
        rows = tuple(
            runtime.database.get_all_rows(
                "stores",
                iterator_return=False,
            )
            or ()
        )
        database_store_rows = len(rows)
        for row in rows:
            plain_row = plain(row)
            row_values = plain_row if isinstance(plain_row, Mapping) else {}
            store_id_raw = row_values.get("store_id")
            try:
                store_id = (
                    None if store_id_raw in (None, "") else int(str(store_id_raw))
                )
            except TypeError, ValueError:
                store_id = None
            online_status = (
                str(row_values.get("store_online_status") or "").strip().casefold()
                or None
            )
            try:
                configuration = store_configuration_from_row(
                    row,
                    fallback_store_id=store_id,
                )
            except Exception as exc:
                invalid_store_rows.append(
                    {
                        "store_id": store_id,
                        "store_name": row_values.get("store_name"),
                        "store_kind": row_values.get("store_kind"),
                        "store_root_uri": row_values.get("store_root_uri"),
                        "online_status": online_status,
                        "error": str(exc) or type(exc).__name__,
                    }
                )
                continue
            configurations[configuration.store_uuid] = configuration
            persisted[configuration.store_uuid] = {
                "store_id": store_id,
                "online_status": online_status,
            }

    return _StoreInventory(
        configurations, persisted, invalid_store_rows, database_store_rows
    )


@dataclass(frozen=True)
class _StatusContext:
    """
    Bundle independently sampled inputs used to render each Store's status without repeating manager reads.

    inventory and manager_configurations distinguish durable presentation from
    registrations; observations and live_store_refs distinguish reported status
    from loaded instances. default_store_ref may be unknown. usage adds up the
    catalogue's claims on each Store, and status supplies attributed issues and their
    counts. Frozen fields retain mutable container references.

    Example:
        >>> context = _StatusContext(inventory, {}, {}, set(), None, {}, status)  # doctest: +SKIP
    """

    inventory: _StoreInventory
    manager_configurations: Mapping[UUID, storage_api.StoreConfiguration]
    observations: Mapping[UUID, storage_api.StoreStatus]
    live_store_refs: set[UUID]
    default_store_ref: UUID | None
    usage: Mapping[UUID, storage_api.StoreUsage]
    status: storage_api.StorageOperationalStatus


def _render_store_status(
    configuration: storage_api.StoreConfiguration,
    context: _StatusContext,
) -> dict[str, Any]:
    """
    Render one Store's configuration, observation, supplied usage, and attributed issue health.

    Registered, loaded, and configuration_in_sync are separate facts; unregistered
    configurations report in-sync by convention. Missing observations yield unknown
    availability except persisted offline/retired labels, and unknown writability
    except configured read-only. Present observations take precedence over those hints.
    Health priority is missing-observation offline/unknown, unavailable, attributed
    error, attributed warning, then healthy; free-text status warnings alone do not
    change that label. Issues match by Store UUID; issue_count and the health label
    cover all of them, and issues lists those which the status lists.

    Replica bytes count declared Asset size per claim, while logical bytes count
    each distinct Asset once. Unknown Assets contribute zero bytes and increment
    unaccounted_replicas. Capacity arithmetic is unclamped; free_percent is rounded
    to two decimals, or None when either capacity is unknown or the total is zero.

    Example:
        >>> record = _render_store_status(configuration, context)  # doctest: +SKIP


    :param configuration: Store configuration chosen for presentation, usually the durable overlay.
    :param context: Shared sampled lookups for manager registrations, status, default selection, Assets, claims, and issues.
    :return: Transport-facing Store record with identity/topology, independent state flags, capacity/accounting, and issue projections.
    """
    observations = context.observations
    persisted = context.inventory.persisted
    manager_configurations = context.manager_configurations
    status = context.status
    live_store_refs = context.live_store_refs
    default_store_ref = context.default_store_ref
    store_ref = configuration.store_uuid
    current_status = observations.get(store_ref)
    persisted_values = persisted.get(store_ref, {})
    online_status = persisted_values.get("online_status")
    registered = store_ref in manager_configurations
    configuration_in_sync = (
        not registered or manager_configurations[store_ref] == configuration
    )
    deliberately_offline = online_status in {"offline", "retired"}

    usage = context.usage.get(store_ref) or storage_api.StoreUsage(store_ref)
    attributed_counts = [
        counted for counted in status.issue_counts if counted.store_ref == store_ref
    ]
    severities = {counted.severity.value for counted in attributed_counts}
    if current_status is None:
        health = "offline" if deliberately_offline else "unknown"
    elif not current_status.available:
        health = "unavailable"
    elif "error" in severities:
        health = "error"
    elif "warning" in severities:
        health = "warning"
    else:
        health = "healthy"

    total_bytes = None if current_status is None else current_status.total_bytes
    free_bytes = None if current_status is None else current_status.free_bytes
    used_bytes = (
        None if total_bytes is None or free_bytes is None else total_bytes - free_bytes
    )
    free_percent = (
        None
        if total_bytes in (None, 0) or free_bytes is None
        else round((free_bytes / total_bytes) * 100, 2)
    )
    available = (
        False
        if current_status is None and deliberately_offline
        else (None if current_status is None else bool(current_status.available))
    )
    writable = (
        False
        if current_status is None and configuration.read_only
        else (None if current_status is None else bool(current_status.writable))
    )
    return {
        "store_uuid": str(store_ref),
        "store_id": persisted_values.get("store_id"),
        "name": configuration.store_name,
        "kind": configuration.store_kind,
        "root": configuration.store_root_uri,
        "url": configuration.store_url,
        "protocol": configuration.store_access_protocol,
        "role": configuration.operational_role,
        "online_status": online_status,
        "supports_folders": bool(configuration.supports_folders),
        "read_only": bool(configuration.read_only),
        "available": available,
        "writable": writable,
        "health": health,
        "registered": registered,
        "loaded": store_ref in live_store_refs,
        "configuration_in_sync": configuration_in_sync,
        "is_default": store_ref == default_store_ref,
        "tags": list(configuration.store_tags),
        "failure_domain": configuration.store_failure_domain,
        "region": configuration.store_region,
        "supported_replica_modes": sorted(
            mode.value for mode in configuration.supported_replica_modes
        ),
        "assets": usage.digital_assets,
        "replicas": usage.replicas,
        "logical_bytes": usage.logical_bytes,
        "replica_bytes": usage.replica_bytes,
        "unaccounted_replicas": usage.unaccounted_replicas,
        "replica_states": dict(sorted(usage.replica_states.items())),
        "replica_modes": dict(sorted(usage.replica_modes.items())),
        "total_bytes": total_bytes,
        "free_bytes": free_bytes,
        "used_bytes": used_bytes,
        "free_percent": free_percent,
        "object_count": (
            None if current_status is None else current_status.object_count
        ),
        "checked_at": (None if current_status is None else current_status.checked_at),
        "message": (None if current_status is None else current_status.message),
        "warnings": ([] if current_status is None else list(current_status.warnings)),
        "issue_count": sum(counted.count for counted in attributed_counts),
        "issues": [
            plain(issue) for issue in status.issues if issue.store_ref == store_ref
        ],
    }


def storage_status(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> OutsideLock:
    """
    Assemble a storage overview from manager status, durable configuration, and counted live replica claims.

    refresh_stores requests manager observation refresh, not a configuration reload.
    Durable rows override manager configuration only in the report. Default-reference
    lookup errors become None; most other enumeration/projection failures propagate.
    Only claims whose state is not the DELETED enum member enter live accounting.
    Stores sort by casefolded name then UUID; global Asset bytes include Assets
    without replicas, and replica totals can include claims for unconfigured Stores.

    Files are judged by what the catalogue last recorded, and counted with the command
    lock released. Totals cover every problem; at most 100 of each kind are listed, and
    issues_not_listed says how many are not. storage.problems.list has every file's.

    Invalid rows, registered-configuration drift, and unregistered configurations
    not marked offline/retired add overview issues. Any such issue, even a warning,
    makes healthy=False despite a healthy manager report. Counts and observations
    are independently sampled, not a transactional or verified-byte snapshot.

    Example:
        >>> overview = storage_status(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing storage observations/registries and canonical Store rows.
    :param query: Query with optional boolean refresh_stores=False; no paging/filter fields are consumed.
    :return: Overall health/time, accounting summary, issue counts, sorted Store records, invalid-row diagnostics, overview issues, and manager status projection.
    """
    payload = _payload(query)
    count, finish = runtime.library.storage.operational_status_steps(
        refresh_stores=boolean(payload, "refresh_stores", False)
    )
    return OutsideLock(count, lambda files: _overview(runtime, finish(files)))


def storage_problems_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List every file's storage problems, a page at a time.

    storage.status counts them all and lists only the first. A page looks through at
    most 20,000 files, so it may hold few problems or none and still not be the last:
    go on until next_after is None. A file's problems stay together, which can make a
    page slightly longer than limit.

    Example:
        >>> page = storage_problems_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose storage manager judges the files.
    :param query: Query with optional code, after (an Asset ID, default 0) and limit (default 100, at most 1,000).
    :return: The problems in Asset order, and next_after to pass as after, or None at the end.
    """
    payload = _payload(query)
    code = payload.get("code")
    if code is not None and not isinstance(code, str):
        raise CoreDispatchError("`code` must be text.")
    after = _optional_int(payload, "after", default=0, minimum=0)
    limit = _optional_int(payload, "limit", default=100, minimum=1)
    assert after is not None and limit is not None
    problems, next_after = runtime.library.storage.file_problems(
        after=after, limit=min(limit, 1000), code=code
    )
    return {
        "problems": [plain(problem) for problem in problems],
        "next_after": next_after,
    }


def _overview(
    runtime: CoreRuntime, status: storage_api.StorageOperationalStatus
) -> dict[str, Any]:
    """
    Present a manager status together with the durable Store configuration.

    Example:
        >>> _overview(runtime, status)["healthy"]  # doctest: +SKIP
        True


    :param runtime: Runtime providing storage registries and canonical Store rows.
    :param status: Manager status with counted usage.
    :return: The overview which storage_status describes.
    """
    manager = runtime.library.storage
    usage = status.usage or storage_api.StorageUsage()
    manager_configurations = {
        configuration.store_uuid: configuration
        for configuration in manager.iter_store_configurations()
    }
    inventory = _load_store_inventory(runtime, manager_configurations)
    configurations = inventory.configurations
    invalid_store_rows = inventory.invalid_rows
    database_store_rows = inventory.row_count

    observations = {
        observation.store_ref: observation.status
        for observation in status.store_statuses
    }
    live_store_refs = {
        store.configuration.store_uuid for store in manager.iter_stores()
    }
    try:
        default_store_ref = manager.get_default_store_ref()
    except Exception:
        default_store_ref = None

    overview_issues: list[dict[str, Any]] = []
    if invalid_store_rows:
        overview_issues.append(
            {
                "code": "invalid_store_configuration",
                "severity": "error",
                "message": (
                    f"{len(invalid_store_rows)} persisted Store row(s) could not be interpreted."
                ),
            }
        )

    context = _StatusContext(
        inventory,
        manager_configurations,
        observations,
        live_store_refs,
        default_store_ref,
        {store.store_ref: store for store in usage.stores},
        status,
    )
    store_records = [
        _render_store_status(configuration, context)
        for configuration in sorted(
            configurations.values(),
            key=lambda value: (value.store_name.casefold(), value.store_uuid.int),
        )
    ]
    drifted_configurations = sum(
        record["registered"] and not record["configuration_in_sync"]
        for record in store_records
    )
    unregistered_online_stores = sum(
        not record["registered"]
        and record["online_status"] not in {"offline", "retired"}
        for record in store_records
    )

    if drifted_configurations:
        overview_issues.append(
            {
                "code": "store_configuration_drift",
                "severity": "warning",
                "message": (
                    f"{drifted_configurations} Store configuration(s) differ from the live "
                    "StorageManager; run `liuxin storage refresh`."
                ),
            }
        )
    if unregistered_online_stores:
        overview_issues.append(
            {
                "code": "store_not_registered",
                "severity": "warning",
                "message": (
                    f"{unregistered_online_stores} online Store configuration(s) are not registered "
                    "with the StorageManager; run `liuxin storage refresh`."
                ),
            }
        )

    issue_severities: Counter[str] = Counter()
    for counted in status.issue_counts:
        issue_severities[counted.severity.value] += counted.count
    replica_state_counts: Counter[str] = Counter()
    for store in usage.stores:
        replica_state_counts.update(store.replica_states)
    known_statuses = [
        record for record in store_records if record["available"] is not None
    ]
    summary = {
        "database_store_rows": database_store_rows,
        "configured_stores": len(configurations),
        "invalid_store_rows": len(invalid_store_rows),
        "registered_stores": len(manager_configurations),
        "loaded_stores": len(live_store_refs),
        "folder_stores": sum(
            bool(record["supports_folders"]) for record in store_records
        ),
        "available_stores": sum(
            record["available"] is True for record in store_records
        ),
        "unavailable_stores": sum(
            record["available"] is False for record in store_records
        ),
        "unknown_availability_stores": (len(store_records) - len(known_statuses)),
        "writable_stores": sum(record["writable"] is True for record in store_records),
        "read_only_stores": sum(bool(record["read_only"]) for record in store_records),
        "configuration_drift": drifted_configurations,
        "unregistered_online_stores": unregistered_online_stores,
        "digital_assets": usage.digital_assets,
        "logical_bytes": usage.logical_bytes,
        "live_replicas": sum(store.replicas for store in usage.stores),
        "replica_bytes": sum(store.replica_bytes for store in usage.stores),
        "replica_states": dict(sorted(replica_state_counts.items())),
        "issues": issue_severities.total() + len(overview_issues),
        "issues_not_listed": issue_severities.total() - len(status.issues),
        "issue_severities": {
            severity: issue_severities.get(severity, 0)
            + sum(issue["severity"] == severity for issue in overview_issues)
            for severity in ("info", "warning", "error")
        },
    }
    healthy = bool(status.healthy) and not overview_issues
    return {
        "healthy": healthy,
        "checked_at": status.checked_at,
        "summary": summary,
        "stores": store_records,
        "invalid_store_rows": invalid_store_rows,
        "overview_issues": overview_issues,
        "status": plain(status),
    }
