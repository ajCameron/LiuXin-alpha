"""Run the shared audit orchestration through storage's verification owner.

The durable handler runs as the Core which owns the library, or opens the library when
there is none; see ``core/long_operations.py``. It records per-replica receipts and checks cancellation between verifications; an in-flight
backend read cannot be preempted. Verification persists storage observations.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.api.jobs.contracts import JobRunContext
from LiuXin_alpha_plugins.api.jobs.models import JobProgressUpdate
from LiuXin_alpha_plugins.jobs import JobHandlerBase

from LiuXin_alpha.configuration import use_preferences
from LiuXin_alpha.core.program_services.payloads import plain
from LiuXin_alpha.core.wire import to_wire
from LiuXin_alpha.storage.api.storage_manager_api import ReplicaState

if TYPE_CHECKING:
    from LiuXin_alpha.core.library_services import LibraryServices
    from LiuXin_alpha.storage.api.storage_manager_api import (
        ReplicaID,
        StorageManagerAPI,
    )


AUDIT_JOB_KIND = "core.storage.audit.v1"


def run_storage_audit(
    manager: StorageManagerAPI,
    *,
    limit: int,
    offset: int,
    calculate_digests: bool,
    run_context: JobRunContext | None = None,
) -> dict[str, Any]:
    """Inspect the current page once, retaining completed receipts on cancellation."""
    selected, total = manager.list_replica_ids(
        frozenset(ReplicaState) - {ReplicaState.DELETED}, offset=offset, limit=limit
    )
    results: list[dict[str, Any]] = []
    cancelled = False
    if run_context is not None:
        run_context.update_progress(
            JobProgressUpdate(
                progress_current=0,
                progress_total=len(selected),
                progress_unit="replicas",
                progress_message="Inspecting selected replicas",
            )
        )
    for replica_id in selected:
        if run_context is not None and run_context.is_cancel_requested():
            cancelled = True
            break
        entry = _verify_replica(
            manager, replica_id, calculate_digests=calculate_digests
        )
        results.append(entry)
        if run_context is not None:
            run_context.log(
                f"Inspected Replica {replica_id}",
                event_json=json.dumps(to_wire(entry), sort_keys=True, allow_nan=False),
            )
            run_context.update_progress(
                JobProgressUpdate(
                    progress_current=len(results),
                    progress_total=len(selected),
                    progress_unit="replicas",
                    progress_message=f"Inspected Replica {replica_id}",
                )
            )
    if run_context is not None:
        cancelled = cancelled or run_context.is_cancel_requested()
    healthy = sum(bool(item["healthy"]) for item in results)
    receipt = {
        "ok": not cancelled and healthy == len(results),
        "offset": offset,
        "limit": limit,
        "total_replicas": total,
        "checked": len(results),
        "healthy": healthy,
        "unhealthy": len(results) - healthy,
        "has_more": offset + len(results) < total,
        "results": results,
    }
    if run_context is not None:
        receipt.update(result_version=1, cancelled=cancelled)
    return receipt


def _verify_replica(
    manager: StorageManagerAPI, replica_id: ReplicaID, *, calculate_digests: bool
) -> dict[str, Any]:
    """Keep the synchronous API's per-replica error and report shapes."""
    entry: dict[str, Any] = {"replica_id": int(replica_id)}
    try:
        record = manager.get_replica_record(replica_id)
        entry["asset_id"] = int(record.digital_asset_id)
        report = manager.verify_replica(replica_id, calculate_digests=calculate_digests)
    except Exception as error:
        entry.update(
            healthy=False,
            error=str(error) or type(error).__name__,
            error_type=type(error).__name__,
        )
    else:
        entry.update(healthy=bool(report.healthy), report=plain(report))
    return entry


class StorageAuditHandler(JobHandlerBase):
    """Run a persisted audit in the library which it was accepted for."""

    job_kind = AUDIT_JOB_KIND

    def __init__(
        self,
        *,
        library_uuid: str,
        open_library: Callable[[], AbstractContextManager[LibraryServices]],
        owner: Callable[[], Any] = lambda: None,
    ) -> None:
        self.library_uuid = library_uuid
        self.open_library = open_library
        self.owner = owner

    def validate_payload(self, payload_json: str) -> None:
        payload = json.loads(payload_json)
        if payload.get("library_uuid") != self.library_uuid:
            raise ValueError("Audit belongs to a different library")
        for field, minimum, maximum in (("limit", 1, 10000), ("offset", 0, None)):
            value = payload.get(field)
            if (
                type(value) is not int
                or value < minimum
                or (maximum is not None and value > maximum)
            ):
                raise ValueError(f"Invalid audit {field}")
        if type(payload.get("calculate_digests")) is not bool:
            raise ValueError("calculate_digests must be a bool")

    def run(self, *, payload_json: str, run_context: JobRunContext) -> dict[str, Any]:
        payload = json.loads(payload_json)
        with self._library(run_context) as (library, preferences):
            if str(library.db.uuid) != self.library_uuid:
                raise ValueError("Library identity changed before audit execution")
            with use_preferences(preferences):
                return to_wire(
                    run_storage_audit(
                        library.storage,
                        limit=payload["limit"],
                        offset=payload["offset"],
                        calculate_digests=payload["calculate_digests"],
                        run_context=run_context,
                    )
                )

    @contextmanager
    def _library(self, run_context: JobRunContext) -> Iterator[tuple[Any, Any]]:
        """Use Core's own library, or open it. Give it with the preferences in force."""
        runtime = self.owner()
        if getattr(runtime, "_catalogue_owner", None) is None:
            with self.open_library() as services:
                yield services.library, services.core_services.preferences
            return
        from LiuXin_alpha.core.long_operations import Turn

        # Cancelling leaves what was checked already, so the audit looks for that itself.
        # Asking also tells whether the claim is still good, and raises if it isn't.
        with Turn(runtime, lambda: bool(run_context.is_cancel_requested())).taken():
            yield runtime.library, runtime.services.preferences
