"""
Assess Assets against their storage policies, suggest target Stores and assign policies, for Core.

Assessments are row-based: they compare an Asset's healthy Replica counts with
its explicit replication and backup policy rows, read through the portable
macros, without verifying Replica bytes. Explicit Asset policy assignment
delegates to the storage owner. Request shapes are declared by the
``storage_graph`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import integer_value
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.program_services.payloads import _payload
from LiuXin_alpha.core.program_services.storage_resource_specs import (
    RESOURCES,
    resource_record,
    storage_macros,
)
from LiuXin_alpha.storage.api import DigitalAssetID
from LiuXin_alpha.storage.backup_copies import library_backup_copies

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime

type _ReplicaReader = Callable[
    [Iterable[int]], Mapping[int, Sequence[Mapping[str, Any]]]
]
"""Grouped Replica reader: Asset IDs to their Replica rows or per-Store counts."""


def _healthy_replica(row: Mapping[str, Any]) -> bool:
    """
    Exclude a small set of bad presence/integrity strings without independently verifying Replica bytes.

    Status text is casefolded but not stripped. Missing, blank, or unrecognized
    statuses pass; this is a permissive row-label filter, not a VERIFIED-state check.

    Example:
        >>> _healthy_replica({}), _healthy_replica({"asset_replica_presence_status": "OFFLINE"})
        (True, False)


    :param row: Replica row carrying optional asset_replica_presence_status and asset_replica_integrity_status fields.
    :return: False for missing/offline/deleted presence or bad/corrupt/failed integrity; True otherwise.
    """
    presence = str(row.get("asset_replica_presence_status") or "").casefold()
    integrity = str(row.get("asset_replica_integrity_status") or "").casefold()
    return presence not in {"missing", "offline", "deleted"} and integrity not in {
        "bad",
        "corrupt",
        "failed",
    }


def storage_asset_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read an Asset, all its Replica/item-link rows, and a separate row-based policy assessment.

    A missing Asset returns an empty-shaped result instead of raising. For a
    present Asset, assessment rereads the Asset and Replicas, so concurrent
    changes can produce inconsistent components or a later not-found error.
    Replica output is not filtered to healthy or available copies.

    Example:
        >>> result = storage_asset_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying portable managed-storage table access.
    :param query: Query with required integer asset_id, excluding None/bool.
    :return: asset, replicas, item_links, and policy components; absent Asset gives None/empty lists/None.
    """
    payload = _payload(query)
    asset_id = _required_int(payload, "asset_id")
    macros = storage_macros(runtime)
    asset_spec = RESOURCES["asset"]
    row = macros.get_row(
        asset_spec.table,
        asset_id,
        id_column=asset_spec.id_column,
    )
    if row is None:
        return {"asset": None, "replicas": [], "item_links": [], "policy": None}
    replica_spec = RESOURCES["replica"]
    link_spec = RESOURCES["asset-item-link"]
    replicas = macros.get_rows(
        replica_spec.table,
        where={"asset_replica_digital_asset_id": asset_id},
        order_by=(replica_spec.id_column,),
    )
    links = macros.get_rows(
        link_spec.table,
        where={"digital_asset_item_link_digital_asset_id": asset_id},
        order_by=(link_spec.id_column,),
    )
    return {
        "asset": resource_record(asset_spec, row),
        "replicas": [resource_record(replica_spec, value) for value in replicas],
        "item_links": [resource_record(link_spec, value) for value in links],
        "policy": _assess(runtime, asset_id),
    }


def _assess(runtime: CoreRuntime, asset_id: int) -> dict[str, Any]:
    """
    Compare row-label-filtered Replica counts with the Asset's explicit replication/backup policy rows.

    Missing policy rows default replication minimum to one and backup minimum
    to the library's backup_copies setting, as the storage manager does. Falsey targets, including zero, fall back to the selected minimum.
    Missing/falsey Replica mode counts as active; mode comparisons are otherwise
    case-sensitive. Counts include multiple claims on one Store and do not
    check byte verification, availability, separation, tags, or inherited policies.

    Example:
        >>> state = _assess(runtime, 7)  # doctest: +SKIP


    :param runtime: Runtime providing macro reads of the Asset, Replicas, and explicit policy IDs.
    :param asset_id: Asset ID passed directly to row lookups; no conversion is performed here.
    :return: Replication/backup counts and minimum/target comparisons plus total and permissively healthy Replica counts.
    :raises CoreDispatchError: With storage_asset_not_found if the Asset row is absent.
    """
    macros = storage_macros(runtime)
    asset = macros.get_row(
        "digital_assets",
        asset_id,
        id_column="digital_asset_id",
    )
    if asset is None:
        raise CoreDispatchError(
            f"Unknown digital asset {asset_id}.",
            code="storage_asset_not_found",
            details={"asset_id": asset_id},
        )
    counter: _ReplicaReader | None = getattr(
        getattr(runtime.database, "metadata_sql", None),
        "count_asset_replicas_for_assets",
        None,
    )
    grouped = callable(counter)
    replicas = (
        counter([asset_id])[asset_id]
        if counter is not None and grouped
        else macros.get_rows(
            "asset_replicas",
            where={"asset_replica_digital_asset_id": asset_id},
            order_by=("asset_replica_id",),
        )
    )
    replication_policy_id = asset.get("digital_asset_replication_policy_id")
    backup_policy_id = asset.get("digital_asset_backup_policy_id")
    replication_policy = (
        None
        if replication_policy_id is None
        else macros.get_row(
            "replication_policies",
            replication_policy_id,
            id_column="replication_policy_id",
        )
    )
    backup_policy = (
        None
        if backup_policy_id is None
        else macros.get_row(
            "backup_policies",
            backup_policy_id,
            id_column="backup_policy_id",
        )
    )
    return _assess_rows(
        asset,
        replicas,
        replication_policy,
        backup_policy,
        library_backup_copies(macros),
        grouped=grouped,
    )


def _assess_rows(
    asset: Mapping[str, Any],
    replicas: Sequence[Mapping[str, Any]],
    replication_policy: Mapping[str, Any] | None,
    backup_policy: Mapping[str, Any] | None,
    default_backup_copies: int,
    *,
    grouped: bool = False,
) -> dict[str, Any]:
    """Apply the existing row-label policy rules to already-read metadata.

    Selection, truthiness and defaults remain Core policy. SQL readers only
    supply raw label groups or rows; they do not consult or replace the
    storage manager's cache. Group counts preserve these row-label rules
    without loading each Replica payload. default_backup_copies is the library's
    setting, for an Asset without a backup policy of its own.
    """
    asset_id = int(asset["digital_asset_id"])
    replication_policy_id = asset.get("digital_asset_replication_policy_id")
    backup_policy_id = asset.get("digital_asset_backup_policy_id")
    healthy = [row for row in replicas if _healthy_replica(row)]
    active = [
        row
        for row in healthy
        if str(row.get("asset_replica_mode") or "active") == "active"
    ]
    backups = [
        row
        for row in healthy
        if str(row.get("asset_replica_mode") or "") in {"backup", "archive"}
    ]

    def count(rows: Sequence[Mapping[str, Any]]) -> int:
        return sum(int(row["row_count"]) for row in rows) if grouped else len(rows)

    total_count, healthy_count = count(replicas), count(healthy)
    active_count, backup_count = count(active), count(backups)
    replication_min = int(
        (replication_policy or {}).get("replication_policy_min_copies", 1)
    )
    replication_target = int(
        (replication_policy or {}).get("replication_policy_target_copies")
        or replication_min
    )
    backup_min = int(
        (backup_policy or {}).get(
            "backup_policy_min_backup_copies", default_backup_copies
        )
    )
    backup_target = int(
        (backup_policy or {}).get("backup_policy_target_backup_copies") or backup_min
    )
    return {
        "asset_id": asset_id,
        "replication": {
            "policy_id": replication_policy_id,
            "minimum": replication_min,
            "target": replication_target,
            "healthy_copies": active_count,
            "meets_minimum": active_count >= replication_min,
            "meets_target": active_count >= replication_target,
        },
        "backup": {
            "policy_id": backup_policy_id,
            "minimum": backup_min,
            "target": backup_target,
            "healthy_copies": backup_count,
            "meets_minimum": backup_count >= backup_min,
            "meets_target": backup_count >= backup_target,
        },
        "replica_count": total_count,
        "healthy_replica_count": healthy_count,
    }


def storage_policy_assess(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Validate the requested Asset ID and return the row-based count assessment.

    This does not invoke the storage manager's effective-policy or verified
    placement assessment; see _assess for its persisted-label/default rules.

    Example:
        >>> state = storage_policy_assess(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing portable Asset/Replica/policy table reads.
    :param query: Query with required integer asset_id, excluding None/bool.
    :return: Assessment dictionary with explicit policy IDs, counts, and minimum/target comparisons.
    """
    return _assess(runtime, _required_int(_payload(query), "asset_id"))


def storage_policy_plan(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Suggest unoccupied, non-read-only Store rows for active and backup copies using row-based target counts.

    Any existing Replica row occupies its Store, regardless of health/state.
    Candidates are read in Store-ID order and filtered only by read_only and
    the relevant mode flag, not availability, tags, separation, capacity, or
    backend feasibility. Each family independently reuses the same candidates.
    Selection checks its count after appending, so an already met target can
    still suggest one placement. No bytes are copied or capacity reserved.

    Example:
        >>> plan = storage_policy_plan(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing portable Asset, Replica, policy, and Store row reads.
    :param query: Query with required integer asset_id.
    :return: Assessment, active-then-backup placement suggestions, and nonnegative per-family shortfalls.
    """
    payload = _payload(query)
    asset_id = _required_int(payload, "asset_id")
    assessment = _assess(runtime, asset_id)
    macros = storage_macros(runtime)
    replicas = macros.get_rows(
        "asset_replicas",
        where={"asset_replica_digital_asset_id": asset_id},
        order_by=("asset_replica_id",),
    )
    occupied = {
        row.get("asset_replica_store_id")
        for row in replicas
        if row.get("asset_replica_store_id") is not None
    }
    stores = macros.get_rows("stores", order_by=("store_id",))
    candidates = [
        row
        for row in stores
        if row.get("store_id") not in occupied
        and not bool(row.get("store_is_read_only", False))
    ]

    def placements(family: str, mode: str) -> list[dict[str, Any]]:
        """
        Select candidate Store rows for one assessed family, checking the requested count after each append.

        Missing capability flags default to supported; only values equal to
        False or zero are excluded. Candidates are not consumed or marked
        occupied, so another family can select the same Store. A zero shortfall
        still permits one eligible selection under the post-append count check.

        Example:
            >>> suggestions = placements("replication", "active")  # doctest: +SKIP


        :param family: Assessment key, replication or backup, supplying target and healthy_copies.
        :param mode: Mode token used in the Store capability-column name and emitted suggestion.
        :return: Ordered store_id/store_name/mode dictionaries, possibly fewer than required or one when none are needed.
        """
        state = assessment[family]
        count = max(0, int(state["target"]) - int(state["healthy_copies"]))
        selected: list[dict[str, Any]] = []
        for store in candidates:
            capability = f"store_supports_{mode}_replica_mode"
            if store.get(capability, True) in {False}:
                continue
            selected.append(
                {
                    "store_id": store.get("store_id"),
                    "store_name": store.get("store_name"),
                    "mode": mode,
                }
            )
            if len(selected) >= count:
                break
        return selected

    replication = placements("replication", "active")
    backup = placements("backup", "backup")
    return {
        "asset_id": asset_id,
        "assessment": assessment,
        "placements": replication + backup,
        "replication_shortfall": max(
            0,
            int(assessment["replication"]["target"])
            - int(assessment["replication"]["healthy_copies"])
            - len(replication),
        ),
        "backup_shortfall": max(
            0,
            int(assessment["backup"]["target"])
            - int(assessment["backup"]["healthy_copies"])
            - len(backup),
        ),
    }


def storage_policy_violations(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Assess every Asset and page those below replication or backup minimums, not merely below targets.

    The historical route summary mentions targets; selection actually uses
    meets_minimum. All Asset/Replica/policy reads precede pagination. limit is
    validated as integers and clamped to 0..5,000, about as many as Core can return, and offset to nonnegative; defaults are
    100/0. Replica and explicit-policy references are batched; assessment stays
    here. Reads are not a pinned snapshot; malformed row data can abort the scan.

    Example:
        >>> result = storage_policy_violations(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing full Asset enumeration and row-based policy assessment.
    :param query: Query with optional integer limit/offset; explicit None is not accepted.
    :return: records window in Asset-ID order, normalized pagination, and completeness relative to the violating subset.
    """
    payload = _payload(query)
    limit = max(0, min(integer_value(payload.get("limit", 100), "limit"), 5_000))
    offset = max(0, integer_value(payload.get("offset", 0), "offset"))
    assets = storage_macros(runtime).get_rows(
        "digital_assets",
        order_by=("digital_asset_id",),
    )
    sql = getattr(runtime.database, "metadata_sql", None)
    counter: _ReplicaReader | None = getattr(
        sql, "count_asset_replicas_for_assets", None
    )
    grouped = callable(counter)
    replicas: Mapping[int, Sequence[Mapping[str, Any]]] = {}
    replication: Mapping[int, Mapping[str, Any]] = {}
    backup: Mapping[int, Mapping[str, Any]] = {}
    backup_copies = 0
    if sql is not None:
        backup_copies = library_backup_copies(storage_macros(runtime))
        replica_reader: _ReplicaReader = (
            counter
            if counter is not None and grouped
            else sql.get_asset_replicas_for_assets
        )
        replicas = replica_reader(int(asset["digital_asset_id"]) for asset in assets)
        replication = sql.get_replication_policies_by_ids(
            asset["digital_asset_replication_policy_id"]
            for asset in assets
            if asset.get("digital_asset_replication_policy_id") is not None
        )
        backup = sql.get_backup_policies_by_ids(
            asset["digital_asset_backup_policy_id"]
            for asset in assets
            if asset.get("digital_asset_backup_policy_id") is not None
        )
    violations: list[dict[str, Any]] = []
    for asset in assets:
        asset_id = int(asset["digital_asset_id"])
        state = (
            _assess(runtime, asset_id)
            if sql is None
            else _assess_rows(
                asset,
                replicas[asset_id],
                replication.get(asset.get("digital_asset_replication_policy_id")),
                backup.get(asset.get("digital_asset_backup_policy_id")),
                backup_copies,
                grouped=grouped,
            )
        )
        if (
            not state["replication"]["meets_minimum"]
            or not state["backup"]["meets_minimum"]
        ):
            violations.append(state)
    selected = violations[offset : offset + limit]
    return {
        "records": selected,
        "offset": offset,
        "limit": limit,
        "complete": offset + len(selected) >= len(violations),
    }


def storage_asset_policies_set(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """Assign explicit policies through storage's atomic record/revision owner.

    Omitted fields are preserved and null clears an assignment. Payload/row
    existence checks precede the manager call; the manager reloads current
    state in its serialized metadata unit, validates recreation rules and
    persists both scalar projections and the record envelope. if_revision
    optionally rejects a stale caller. Reconciliation happens after commit,
    so a later cache-refresh failure does not roll back the owned mutation.

    Example:
        >>> receipt = storage_asset_policies_set(runtime, command)  # doctest: +SKIP

    :param runtime: Runtime with an enabled storage manager and macro readers.
    :param command: Asset ID, one or both policy assignments and optional if_revision.
    :return: Applied assignments, updated=True and the committed record revision.
    """
    payload = _payload(command)
    asset_id = _required_int(payload, "asset_id")
    macros = storage_macros(runtime)
    asset = macros.get_row(
        "digital_assets",
        asset_id,
        id_column="digital_asset_id",
    )
    if asset is None:
        raise CoreDispatchError(
            f"Unknown digital asset {asset_id}.",
            code="storage_asset_not_found",
        )
    values: dict[str, Any] = {}
    for name, table, id_column in (
        (
            "replication_policy_id",
            "replication_policies",
            "replication_policy_id",
        ),
        ("backup_policy_id", "backup_policies", "backup_policy_id"),
    ):
        if name not in payload:
            continue
        policy_id = payload.get(name)
        if policy_id is not None:
            if isinstance(policy_id, bool):
                raise CoreDispatchError(f"`{name}` must be an integer or null.")
            policy_id = int(policy_id)
            if (
                macros.get_row(
                    table,
                    policy_id,
                    id_column=id_column,
                )
                is None
            ):
                raise CoreDispatchError(
                    f"Unknown {name} {policy_id}.",
                    code="storage_policy_not_found",
                )
        values[f"digital_asset_{name}"] = policy_id
    if not values:
        raise CoreDispatchError(
            "Provide `replication_policy_id` or `backup_policy_id`."
        )
    manager = runtime.library.storage
    assignments = {
        key.removeprefix("digital_asset_"): value for key, value in values.items()
    }
    revision = payload.get("if_revision")
    if len(assignments) == 2:
        record = manager.set_digital_asset_policies(
            DigitalAssetID(asset_id), if_revision=revision, **assignments
        )
    elif "replication_policy_id" in assignments:
        record = manager.set_digital_asset_replication_policy(
            DigitalAssetID(asset_id),
            assignments["replication_policy_id"],
            if_revision=revision,
        )
    else:
        record = manager.set_digital_asset_backup_policy(
            DigitalAssetID(asset_id),
            assignments["backup_policy_id"],
            if_revision=revision,
        )
    return runtime.services.reconcile(
        {
            "asset_id": asset_id,
            "policies": {
                key.removeprefix("digital_asset_"): value
                for key, value in values.items()
            },
            "updated": True,
            "revision": record.revision,
        }
    )
