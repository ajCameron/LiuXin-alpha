"""Publish files as a squashfs Store: the job builds the archive, the owner records it."""

from __future__ import annotations

import dataclasses
import hashlib
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

from LiuXin_alpha.core.claimed_work import Step, StepOwner, Work
from LiuXin_alpha.errors import InputIntegrityError


def _archive(owner: StepOwner) -> str | None:
    path = owner.options.get("archive") or owner.options.get("output_archive")
    return None if path in (None, "") else str(path)


def _store_id(owner: StepOwner) -> int:
    """Find the Store the captured job publishes; the worker does not choose it."""
    if "store_id" in owner.options:
        return int(owner.options["store_id"])
    root = str(Path(str(_archive(owner))).expanduser().resolve())
    found = owner.database.macros.get_rows("stores", where={"store_root_uri": root})
    if len(found) != 1:
        raise ValueError("The archive's Store is not declared")
    return int(found[0]["store_id"])


def _plan(owner: StepOwner) -> Any:
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import (
        plan_squashfs_publication,
    )

    return plan_squashfs_publication(
        owner.database, store_id=_store_id(owner), output_archive=_archive(owner)
    )


def sources(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """List the captured files nobody has hashed yet, so the job can."""
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import unhashed_sources

    if "file_ids" not in owner.options:
        return {"unhashed": []}
    found = unhashed_sources(owner.database, owner.options["file_ids"])
    return {"unhashed": [[file_id, str(path)] for file_id, path in found]}


def declare(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Declare the archive's Store and put the captured files in it.

    A job which finds its archive already published leaves both as they are.
    """
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import (
        LOCKED_SQUASHFS_STORE_KIND,
        designate_files_for_squashfs_store,
        ensure_open_squashfs_store,
    )

    if "file_ids" not in owner.options:
        return {}
    if owner.resumed:
        root = str(Path(str(_archive(owner))).expanduser().resolve())
        for row in owner.database.macros.get_rows(
            "stores", where={"store_root_uri": root}
        ):
            if row["store_kind"] == LOCKED_SQUASHFS_STORE_KIND:
                return {}
    store = ensure_open_squashfs_store(
        owner.database,
        archive_path=str(_archive(owner)),
        store_name=owner.options["store_name"],
    )
    designate_files_for_squashfs_store(
        owner.database,
        store_id=int(store["store_id"]),
        designations=[int(file_id) for file_id in owner.options["file_ids"]],
        measured={int(file_id): sha256 for file_id, sha256 in arguments["measured"]},
    )
    return {}


def plan(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Say what the archive should contain.

    Only a job continuing its own work may find the archive already published.
    """
    planned = _plan(owner)
    if planned.published and not owner.resumed:
        raise ValueError("The Store is already a published SquashFS archive")
    return dataclasses.asdict(planned)


def record(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Record the built archive and every member's outcome together."""
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import (
        SquashfsMember,
        record_squashfs_publication,
    )

    planned = _plan(owner)
    if planned.published:
        raise ValueError("The archive is already published")
    added, known = record_squashfs_publication(
        owner.database,
        planned,
        [SquashfsMember(**member) for member in arguments["files"]],
        arguments["build"],
        duplicate_verified_files=owner.options.get("duplicate_verified_files", True),
    )
    return {"added": added, "known": known}


def fail(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Mark the Store as failed, as far as its state allows."""
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import (
        fail_squashfs_publication,
    )

    fail_squashfs_publication(
        owner.database, store_id=_store_id(owner), detail=str(arguments["detail"])[:200]
    )
    return {}


def refresh(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Make the published Store usable in the owner."""
    report = owner.storage().synchronize_configurations()
    if report.failed_configurations:
        raise ValueError("The published Store could not be loaded")
    return {}


def adopt(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Register the published members and their sources as Replicas."""
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import adopt_squashfs_members

    if not owner.options.get("duplicate_verified_files", True):
        return {"assets": 0, "replicas": 0}
    assets, replicas = adopt_squashfs_members(
        owner.database, owner.storage(), store_id=_store_id(owner)
    )
    return {"assets": assets, "replicas": replicas}


def can_continue(owner: StepOwner) -> bool:
    """Say whether an interrupted publication may finish by itself.

    It may once its archive is recorded, when only its Replicas can be missing. Before that
    an archive may exist which nothing accounts for, so a person decides.
    """
    try:
        return bool(_plan(owner).published)
    except InputIntegrityError, ValueError:
        return False


STEPS = {
    "publish.sources": Step(sources),
    "publish.declare": Step(declare, "declare"),
    "publish.plan": Step(plan),
    "publish.record": Step(record, "write"),
    "publish.fail": Step(fail, "declare"),
    "publish.refresh": Step(refresh),
    "publish.adopt": Step(adopt, "write"),
}


class _OwnerRecords:
    """Keep a publication's records through the owner."""

    def __init__(self, work: Work):
        self._work = work

    def record(
        self, files: Sequence[Any], build: Mapping[str, object]
    ) -> tuple[int, int]:
        answer = self._work.step(
            "publish.record",
            files=[dataclasses.asdict(member) for member in files],
            build=dict(build),
        )
        return answer["added"], answer["known"]

    def fail(self, detail: str) -> None:
        self._work.step("publish.fail", detail=detail)

    def refresh(self) -> None:
        self._work.step("publish.refresh")

    def adopt(self) -> tuple[int, int]:
        answer = self._work.step("publish.adopt")
        return answer["assets"], answer["replicas"]


def _sha256(path: Path, work: Work) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
            work.checkpoint()
    return digest.hexdigest()


def publish(work: Work, options: Mapping[str, Any]) -> Any:
    """Build the captured archive, and have the owner record what came of it."""
    from LiuXin_alpha.storage.reconcile.squashfs_db_sync import (
        SquashfsMember,
        SquashfsPublicationPlan,
        run_squashfs_publication,
    )

    unhashed = work.step("publish.sources")["unhashed"]
    work.step(
        "publish.declare",
        measured=[[file_id, _sha256(Path(path), work)] for file_id, path in unhashed],
    )
    planned = work.step("publish.plan")
    members = [SquashfsMember(**member) for member in planned.pop("files")]
    return run_squashfs_publication(
        SquashfsPublicationPlan(**planned, files=members),
        _OwnerRecords(work),
        compression=str(options["compression"]),
        deterministic=bool(options["deterministic"]),
        force=bool(options["force"]),
        strict=bool(options["strict"]),
        refresh=bool(options["refresh_storage_manager"]),
        checkpoint=work.checkpoint,
    )
