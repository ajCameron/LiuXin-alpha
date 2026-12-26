"""Run a saved backup: the job builds the archive, the owner keeps its progress."""

from __future__ import annotations

import dataclasses
from typing import Any

from LiuXin_alpha.core.claimed_work import LentStores, Step, StepOwner, Work


def _repository(owner: StepOwner) -> Any:
    from LiuXin_alpha.storage.backup import BackupWorkflowRepository

    return BackupWorkflowRepository(owner.database)


def load(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Read the plan and its last saved progress."""
    from LiuXin_alpha.storage.backup.backup_workflow_repository import (
        checkpoint_to_json,
        declaration_to_json,
    )

    if "backup_presence_links" not in owner.database.get_tables():
        # PostgreSQL catalogues have none. Say so before building an archive, not after.
        raise ValueError(
            "This catalogue cannot record what an archive contains, "
            "which a saved backup needs"
        )
    saved = _repository(owner).load_checkpoint(owner.options["workflow_id"])
    return {
        "declaration": declaration_to_json(saved.declaration),
        "checkpoint": checkpoint_to_json(saved),
    }


def prepare(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Keep the workspace and builder settings chosen when the archive is started.

    A plan is saved without them, and progress is only accepted for the plan as saved.
    Nothing else about the plan can be changed here.
    """
    from LiuXin_alpha.storage.backup.backup_workflow_repository import (
        declaration_from_json,
    )

    repository, workflow_id = _repository(owner), owner.options["workflow_id"]
    saved = repository.load_checkpoint(workflow_id)
    started = declaration_from_json(arguments["declaration"])
    kept = dict(started.options)
    if (
        dataclasses.replace(
            saved.declaration,
            options=started.options,
            staging_target=started.staging_target,
        )
        != started
        or any(kept.get(name) != value for name, value in saved.declaration.options)
        or saved.next_source_index
    ):
        raise ValueError("A started backup cannot change its plan")
    repository.save_workflow_declaration(
        started, workflow_id=workflow_id, status=saved.status
    )
    return {}


def save(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Save progress, with only the reports the owner does not have yet."""
    from LiuXin_alpha.storage.backup.backup_workflow_repository import (
        checkpoint_from_json,
    )

    repository, workflow_id = _repository(owner), owner.options["workflow_id"]
    saved = repository.load_checkpoint(workflow_id)
    repository.save_checkpoint(
        workflow_id, checkpoint_from_json(saved, arguments["checkpoint"])
    )
    return {}


def finish(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Record the outcome already saved, and register a complete archive as a Store."""
    from LiuXin_alpha.core.workflow_jobs import _plain
    from LiuXin_alpha.storage.api import BackupWorkflowResult, WorkflowStatus
    from LiuXin_alpha.storage.backup import BackupArtifactRegistry

    repository, workflow_id = _repository(owner), owner.options["workflow_id"]
    saved = repository.load_checkpoint(workflow_id)
    result = BackupWorkflowResult(
        saved.declaration,
        saved.status,
        workflow_id=workflow_id,
        output_artifact_reference=saved.output_artifact_reference,
        source_reports=saved.source_reports,
        completed_steps=saved.completed_steps,
        last_error=saved.last_error,
        final_checkpoint=saved,
    )
    if saved.status is not WorkflowStatus.COMPLETE:
        repository.record_result(workflow_id, result)
        return {"registered": None}
    registration = BackupArtifactRegistry(
        owner.database, storage_manager=owner.storage()
    ).register_artifact(workflow_id, result, link_sources=True)
    return {"registered": _plain(registration)}


STEPS = {
    "backup.load": Step(load),
    "backup.prepare": Step(prepare, "write"),
    "backup.save": Step(save, "write"),
    "backup.finish": Step(finish, "write"),
}


def run_saved_backup(work: Work, workflow_id: int) -> dict[str, Any]:
    """Continue a saved backup from its last progress until it completes or fails.

    Starting a failed backup tries the step it failed on again.
    """
    from LiuXin_alpha.core.workflow_jobs import _plain
    from LiuXin_alpha.storage.api import BackupWorkflowCheckpoint, WorkflowStatus
    from LiuXin_alpha.storage.backup import SquashfsBackupWorkflow
    from LiuXin_alpha.storage.backup.backup_workflow_repository import (
        checkpoint_from_json,
        checkpoint_to_json,
        declaration_from_json,
        declaration_to_json,
    )

    loaded = work.step("backup.load")
    state = checkpoint_from_json(
        BackupWorkflowCheckpoint(
            declaration_from_json(loaded["declaration"]),
            WorkflowStatus.DRAFT,
            workflow_id=workflow_id,
        ),
        loaded["checkpoint"],
    )
    if state.status is not WorkflowStatus.COMPLETE:
        saved = state
        stores: Any = LentStores(work)
        workflow = SquashfsBackupWorkflow.from_checkpoint(state, storage_manager=stores)
        started = workflow.progress().declaration
        if started != saved.declaration:
            work.step("backup.prepare", declaration=declaration_to_json(started))
        reports = len(saved.source_reports)
        while True:
            work.checkpoint()
            state = workflow.run_next()
            work.step(
                "backup.save",
                checkpoint=checkpoint_to_json(state, reports_from=reports),
            )
            reports = len(state.source_reports)
            if state.status.terminal:
                break
    registered = work.step("backup.finish")["registered"]
    return {
        "workflow_id": workflow_id,
        "state": _plain(state),
        "registered_output": registered,
    }
