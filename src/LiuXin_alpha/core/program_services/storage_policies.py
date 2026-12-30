"""
Assess Assets against their storage policies, suggest target Stores and assign policies, for Core.

Assessments come from the storage manager, by the rules of ``storage.status``: they
go by what was last recorded about an Asset's copies, without looking at the bytes.
Core used to have rules of its own, and gave other answers. Explicit Asset policy
assignment delegates to the storage owner. Request shapes are declared by the
``storage_graph`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.dispatch import OutsideLock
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

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime
    from LiuXin_alpha.storage.storage_manager.file_tally import (
        FileTally,
        PolicyReport,
        Standing,
    )

# About as many as Core can return.
MOST_VIOLATIONS = 4_000


def storage_asset_get(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Read an Asset, all its Replica/item-link rows, and a separate policy assessment.

    A missing Asset returns an empty-shaped result instead of raising. For a
    present Asset, assessment rereads the Asset and Replicas, so concurrent
    changes can produce inconsistent components or a later not-found error.
    Replica output is not filtered to healthy or available copies.

    Example:
        >>> result = storage_asset_get(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying managed-storage tables and the storage manager.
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
    Ask the storage manager where one Asset stands with its policies.

    Example:
        >>> state = _assess(runtime, 7)  # doctest: +SKIP


    :param runtime: Runtime whose storage manager judges the Asset.
    :param asset_id: Asset ID.
    :return: The assessment which _assessment describes.
    :raises CoreDispatchError: With storage_asset_not_found if the Asset row is absent.
    """
    asset = storage_macros(runtime).get_row(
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
    return _assessment(asset_id, runtime.library.storage.file_policies(asset_id))


def _assessment(asset_id: int, report: PolicyReport) -> dict[str, Any]:
    """
    Present where an Asset stands with its policies.

    healthy_copies are verified, of the policy's kind, and in Stores which answer now and
    which the policy allows. counted_copies are those of them which are far enough apart
    for it, up to its target, and decide whether it is met. If a policy can't be read or
    applied, problem says why, its numbers are None and nothing is met.

    Example:
        >>> from LiuXin_alpha.storage.storage_manager.file_tally import PolicyReport
        >>> _assessment(7, PolicyReport(None, None, 1, 0, 0, "unknown policy"))["problem"]
        'unknown policy'


    :param asset_id: Asset ID.
    :param report: The storage manager's report on it.
    :return: Both policies' numbers, how many copies there are, how many of any kind are healthy, and problem.
    """

    def family(standing: Standing | None) -> dict[str, Any]:
        """Present one policy."""
        return {
            "policy_id": standing and standing.policy_id,
            "minimum": standing and standing.minimum,
            "target": standing and standing.target,
            "healthy_copies": standing and standing.healthy,
            "counted_copies": standing and standing.counted,
            "meets_minimum": standing is not None and standing.meets_minimum,
            "meets_target": standing is not None and standing.meets_target,
        }

    return {
        "asset_id": asset_id,
        "replication": family(report.replication),
        "backup": family(report.backup),
        "replica_count": report.copies,
        "healthy_replica_count": report.healthy,
        "problem": report.problem,
    }


def storage_policy_assess(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Validate the requested Asset ID and say where it stands with its policies.

    The rules are those of storage.status; see _assessment.

    Example:
        >>> state = storage_policy_assess(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose storage manager judges the Asset.
    :param query: Query with required integer asset_id, excluding None/bool.
    :return: Assessment dictionary with explicit policy IDs, counts, minimum/target comparisons, and problem.
    """
    return _assess(runtime, _required_int(_payload(query), "asset_id"))


def storage_policy_plan(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Suggest unoccupied, non-read-only Store rows for active and backup copies still wanted by the policies.

    Any existing Replica row occupies its Store, regardless of health/state.
    Candidates are read in Store-ID order and filtered only by read_only and
    the relevant mode flag, not availability, tags, separation, capacity, or
    backend feasibility. Each family independently reuses the same candidates.
    A copy which isn't verified doesn't count, so verifying it may do instead of
    a new one. No bytes are copied or capacity reserved.

    Example:
        >>> plan = storage_policy_plan(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing Asset, Replica and Store row reads, and the storage manager.
    :param query: Query with required integer asset_id.
    :return: Assessment, active-then-backup placement suggestions, and nonnegative per-family shortfalls.
    :raises CoreDispatchError: With storage_policy_unusable if a policy can't be read or applied.
    """
    payload = _payload(query)
    asset_id = _required_int(payload, "asset_id")
    assessment = _assess(runtime, asset_id)
    if assessment["problem"] is not None:
        raise CoreDispatchError(
            f"Can't plan for digital asset {asset_id}: {assessment['problem']}",
            code="storage_policy_unusable",
            details={"asset_id": asset_id},
        )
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
        Select candidate Store rows for one assessed family, as many as its target is short of.

        Missing capability flags default to supported; only values equal to
        False or zero are excluded. Candidates are not consumed or marked
        occupied, so another family can select the same Store.

        Example:
            >>> suggestions = placements("replication", "active")  # doctest: +SKIP


        :param family: Assessment key, replication or backup, supplying target and counted_copies.
        :param mode: Mode token used in the Store capability-column name and emitted suggestion.
        :return: Ordered store_id/store_name/mode dictionaries, possibly fewer than required.
        """
        state = assessment[family]
        count = max(0, int(state["target"]) - int(state["counted_copies"]))
        selected: list[dict[str, Any]] = []
        for store in candidates:
            if len(selected) >= count:
                break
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
            - int(assessment["replication"]["counted_copies"])
            - len(replication),
        ),
        "backup_shortfall": max(
            0,
            int(assessment["backup"]["target"])
            - int(assessment["backup"]["counted_copies"])
            - len(backup),
        ),
    }


def storage_policy_violations(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> OutsideLock:
    """
    Page the Assets below replication or backup minimums, not merely below targets.

    They are those which storage.status counts, by the same rules. Assets are counted with
    the command lock released, and all of them for each page; storage.problems.list pages
    through a large library faster. An Asset whose policies can't be read or applied is
    listed too, with its problem. limit is clamped to 0..4,000, about as many as Core can
    return, and offset to nonnegative; defaults are 100/0. Pages are not a pinned snapshot.

    Example:
        >>> result = storage_policy_violations(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose storage manager judges the Assets.
    :param query: Query with optional integer limit/offset; explicit None is not accepted.
    :return: records window in Asset-ID order, their total, normalized pagination, and completeness relative to the violating subset.
    """
    payload = _payload(query)
    limit = max(
        0, min(integer_value(payload.get("limit", 100), "limit"), MOST_VIOLATIONS)
    )
    offset = max(0, integer_value(payload.get("offset", 0), "offset"))
    count, judge = runtime.library.storage.policy_violation_steps(
        offset=offset, limit=limit
    )

    def finish(files: FileTally) -> dict[str, Any]:
        """Present one page."""
        found, total = judge(files)
        return {
            "records": [_assessment(asset_id, report) for asset_id, report in found],
            "total": total,
            "offset": offset,
            "limit": limit,
            "complete": offset + len(found) >= total,
        }

    return OutsideLock(count, finish)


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
