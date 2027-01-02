"""Adapt captured application workflows to the existing durable jobs executor."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.api.jobs.contracts import (
    JobHandlerAPI,
    JobOutcomeFailure,
    JobRunContext,
)

from LiuXin_alpha.configuration import CapturedPreferences, use_preferences
from LiuXin_alpha.core.wire import to_wire
from LiuXin_alpha.core.worker_gateway import worker_owner
from LiuXin_alpha.databases import command_outbox
from LiuXin_alpha.databases.hidden_passwords import fill_in_connection
from LiuXin_alpha.jobs.models import JobDefinition, JobResultPolicy

if TYPE_CHECKING:
    from LiuXin_alpha.core.durable_jobs import DurableJobService

KIND = "core.workflow.v1"
FUNCTIONS = frozenset(
    (
        "run_ingest_disk_job",
        "run_ingest_metadata_plan_job",
        "run_ingest_metadata_apply_job",
        "run_application_operation_job",
        "run_sync_store_job",
        "run_ingest_remote_html_job",
        "run_ingest_web_job",
        "run_conversion_job",
        "run_squashfs_backup_job",
        "run_publish_open_squashfs_store_job",
        "run_publish_squashfs_files_job",
        "run_persisted_backup_job",
        "run_metadata_identify_job",
        "run_metadata_cover_job",
        "run_provider_acquire_job",
        "run_provider_refresh_job",
    )
)


class WorkflowHandler(JobHandlerAPI):
    """Execute only registered Core workflows; arbitrary imports are never accepted."""

    job_kind = KIND
    guarded_execution = True

    def admission_reason(self, payload_json: str) -> str | None:
        """Reopen captured provider policy before admitting a fresh workflow worker."""
        payload = json.loads(payload_json)
        if payload.get("function") not in (
            "run_provider_acquire_job",
            "run_provider_refresh_job",
        ):
            return None
        from pathlib import Path

        from LiuXin_alpha.plugins.management.policy import PluginPolicy
        from LiuXin_alpha.plugins.provider_sources import ProviderSources

        kwargs = payload["kwargs"]
        sources = ProviderSources(kwargs["source_directory"])
        config = sources.get(kwargs["provider_id"], kwargs["configuration_revision"])
        path = kwargs.get("plugin_policy_path")
        if path is None:
            # Earlier jobs predate explicit policy capture. Prefer their captured
            # component owner; a source-adjacent fallback covers older captures.
            paths = payload.get("preferences", {}).get("paths") or {}
            directory = (
                paths.get("components") or Path(kwargs["source_directory"]).parent
            )
            path = Path(directory) / "plugins" / "management.sqlite"
        return PluginPolicy(path).reason(config.plugin, config.provider_id)

    def execution_key(self, payload_json: str) -> str | None:
        payload = json.loads(payload_json)
        if payload["function"] == "run_provider_acquire_job":
            kwargs = payload["kwargs"]
            target = hashlib.sha256(
                (kwargs["store_uuid"] + ":" + kwargs["destination_key"]).encode()
            ).hexdigest()
            return "provider-acquire:" + target
        if payload["function"] == "run_provider_refresh_job":
            kwargs = payload["kwargs"]
            return (
                "provider-refresh:"
                + hashlib.sha256(
                    (kwargs["source_directory"] + ":" + kwargs["provider_id"]).encode()
                ).hexdigest()
            )
        if payload["function"] == "run_persisted_backup_job":
            return f"backup:{self.library_uuid}:{payload['kwargs']['workflow_id']}"
        if payload["function"] == "run_ingest_metadata_apply_job":
            return f"metadata-apply:{self.library_uuid}:{payload['kwargs']['application_id']}"
        return None

    def can_resume(self, payload_json: str) -> bool:
        self.validate_payload(payload_json)
        payload = json.loads(payload_json)
        if payload["function"] == "run_provider_acquire_job":
            from LiuXin_alpha.core.provider_workflows import can_resume

            return can_resume(payload["kwargs"])
        if payload["function"] == "run_provider_refresh_job":
            return True
        if payload["function"] == "run_persisted_backup_job":
            from LiuXin_alpha.storage.backup import BackupWorkflowRepository
            from LiuXin_alpha.storage.backup.recovery import can_continue

            owner: Any = self._owner()
            if owner is None:
                return False  # Only the catalogue's owner can say what was saved.
            with owner._command_lock:
                saved = BackupWorkflowRepository(owner.database).load_checkpoint(
                    payload["kwargs"]["workflow_id"]
                )
            return can_continue(saved)
        if payload["function"] in (
            "run_publish_open_squashfs_store_job",
            "run_publish_squashfs_files_job",
        ):
            from LiuXin_alpha.core import claimed_work, squashfs_publish_steps
            from LiuXin_alpha.core.worker_gateway import step_storage

            owner = self._owner()
            if owner is None:
                return False
            options = claimed_work.bound_options(payload["function"], payload["kwargs"])
            with owner._command_lock:
                return squashfs_publish_steps.can_continue(
                    claimed_work.StepOwner(owner.database, step_storage(owner), options)
                )
        if payload["function"] == "run_ingest_web_job":
            # Earlier jobs don't say which run they began, so a person has to.
            return bool(payload["kwargs"].get("request_id"))
        # These read or register idempotently, so an interrupted run can rerun;
        # a metadata plan only reads the catalogue and rewrites its plan file.
        return payload["function"] in {
            "run_ingest_metadata_apply_job",
            "run_sync_store_job",
            "run_ingest_disk_job",
            "run_ingest_remote_html_job",
            "run_ingest_metadata_plan_job",
            "run_metadata_identify_job",
            "run_metadata_cover_job",
        }

    def __init__(
        self,
        library_uuid: str,
        *,
        owner: Callable[[], object | None] = lambda: None,
    ) -> None:
        """Bind one library, and the Core whose own worker runs its workflows."""
        self._owner = owner
        self.library_uuid = library_uuid

    def validate_payload(self, payload_json: str) -> None:
        payload = json.loads(payload_json)
        if payload.get("library_uuid") != self.library_uuid:
            raise ValueError("Workflow belongs to another library")
        if payload.get("function") not in FUNCTIONS or not isinstance(
            payload.get("kwargs"), dict
        ):
            raise ValueError("Unknown workflow or invalid captured arguments")
        if not isinstance(payload.get("preferences", {}).get("values"), dict):
            raise ValueError("Workflow requires captured preferences")

    def run(self, *, payload_json: str, run_context: JobRunContext) -> dict[str, Any]:
        self.validate_payload(payload_json)
        payload = json.loads(payload_json)
        from LiuXin_alpha.core import workflow_jobs
        from LiuXin_alpha.core.workflow_context import workflow_context
        from LiuXin_alpha.storage.operation_context import operation_scope

        preferences = CapturedPreferences(**payload["preferences"])
        run_context.raise_if_cancel_requested()
        with (
            use_preferences(preferences),
            workflow_context(run_context, self.library_uuid),
            worker_owner(self._owner()),
            operation_scope(run_context.raise_if_cancel_requested),
        ):
            # It was saved without the library's password, which its Core knows.
            owner: Any = self._owner()
            kwargs = fill_in_connection(
                payload["kwargs"],
                None if owner is None else owner.services.database_connection,
            )
            kwargs.pop("plugin_policy_path", None)
            if payload["function"] == "run_ingest_metadata_apply_job":
                from LiuXin_alpha.core.metadata_apply_workflow import run

                result = to_wire(run(**kwargs))
            else:
                result = to_wire(getattr(workflow_jobs, payload["function"])(**kwargs))
        # Providers which use an event-like cancellation API return normally.
        # Acknowledgement belongs to the executor and must retain timeout state.
        if run_context.deadline_exceeded():
            from LiuXin_alpha_plugins.api.jobs.contracts import JobDeadlineExceeded

            raise JobDeadlineExceeded(
                "Workflow returned after its execution deadline; inspect retained effects",
                result,
            )
        if run_context.is_cancel_requested():
            raise JobOutcomeFailure(
                "Cancellation acknowledged after workflow returned; inspect retained effects",
                result,
                cancelled=True,
            )
        state = result.get("state", result.get("status", ""))
        if isinstance(state, dict):
            state = state.get("status", "")
        state = str(state).lower()
        if (
            state in ("failed", "cancelled", "aborted")
            or result.get("ok") is False
            or result.get("errors")
            or result.get("exists") is False
        ):
            raise JobOutcomeFailure(
                "Workflow reported incomplete effects; inspect its receipt",
                result,
                cancelled=state == "cancelled",
            )
        return result


def publish(service: DurableJobService, *, limit: int = 32) -> list[str]:
    """Deliver committed intents idempotently, retaining undelivered work on failure."""
    opener = getattr(service, "_open_outbox_library", service._open_library)
    with opener() as services:
        database = services.library.db
        if str(database.uuid) != service.library_uuid:
            raise ValueError("Outbox belongs to a replaced catalogue")
        schema = getattr(database.driver, "schema", None)
        with database.macros.read_transaction() as connection:
            entries = command_outbox.pending(connection, schema, limit)
        delivered = []
        for command_id, intent in entries:
            payload = json.dumps(intent, sort_keys=True, allow_nan=False)
            handler = WorkflowHandler(service.library_uuid)
            handler.validate_payload(payload)
            run = service.repository.submit_job(
                JobDefinition(
                    job_kind=KIND,
                    job_name=intent["label"],
                    payload_json=payload,
                    timeout_s=intent.get("timeout_s"),
                    result_policy=JobResultPolicy.KEEP_ALL,
                ),
                request_key="core.command:"
                + hashlib.sha256(command_id.encode("utf-8")).hexdigest(),
            )
            job_id = service._job_id(run.job_run_id)
            with database.macros.transaction(serialized=True) as connection:
                command_outbox.acknowledge(connection, command_id, job_id, schema)
            delivered.append(job_id)
        return delivered
