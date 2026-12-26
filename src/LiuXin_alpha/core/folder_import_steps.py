"""Run ``ingest disk``: scan a folder, and copy its files into a managed Store if asked."""

from __future__ import annotations

from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any
from uuid import UUID

from LiuXin_alpha.core.claimed_work import Step, StepOwner, Work
from LiuXin_alpha.core.store_sync_workflow import SyncedStore, disk_scan, synchronise
from LiuXin_alpha.storage.reconcile.file_registration import FoundFile, Registered

MAX_COPIES = 10


def _choices(owner: StepOwner) -> dict[str, Any]:
    options = owner.options["folder_options"]
    if options is None:
        raise ValueError("This import was not asked to make copies")
    return dict(options)


def destination(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Check or create the Store the captured job chose for its copies."""
    from LiuXin_alpha.ingest.folder import check_folder_options, prepare_destination
    from LiuXin_alpha.ingest.native_disk import disk_root

    options = _choices(owner)
    check_folder_options(options)
    chosen = prepare_destination(
        owner.storage(),
        disk_root(owner.options["disk_path"]),
        options,
        resumed=owner.resumed,
    )
    return {"store_uuid": None if chosen is None else str(chosen)}


def _copy_store(owner: StepOwner, claimed: str) -> UUID:
    """Accept only the Store the captured job chose, however the worker spells it."""
    from LiuXin_alpha.ingest.folder import chosen_store

    chosen = chosen_store(owner.storage(), _choices(owner))
    if chosen is None or chosen != UUID(claimed):
        raise ValueError("Copies belong to another Store")
    return chosen


def plan(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Say where the copies of some registered files are, or belong."""
    from LiuXin_alpha.ingest.folder import plan_copies
    from LiuXin_alpha.ingest.native_disk import disk_root, find_disk_store

    keys = arguments["keys"]
    if not 1 <= len(keys) <= MAX_COPIES:
        raise ValueError("Too many copies in one step")
    manager = owner.storage()
    source = find_disk_store(manager, disk_root(owner.options["disk_path"]))
    if source is None:
        raise ValueError("The folder is not registered")
    store = _copy_store(owner, arguments["store_uuid"])
    return {"copies": plan_copies(manager, source, store, keys)}


def record(owner: StepOwner, arguments: dict[str, Any]) -> dict[str, Any]:
    """Record what the worker found at some copies."""
    from LiuXin_alpha.ingest.folder import record_copies

    copies = arguments["copies"]
    if not 1 <= len(copies) <= MAX_COPIES:
        raise ValueError("Too many copies in one step")
    record_copies(owner.storage(), _copy_store(owner, arguments["store_uuid"]), copies)
    return {}


STEPS = {
    "copies.destination": Step(destination, "declare"),
    "copies.plan": Step(plan),
    "copies.record": Step(record, "write"),
}


class _Steps:
    """Ask the owner about copies in one Store."""

    def __init__(self, work: Work, store_uuid: str):
        self._work, self._store_uuid = work, store_uuid

    def plan(self, keys: list[str]) -> list[dict[str, Any]]:
        answer = self._work.step("copies.plan", store_uuid=self._store_uuid, keys=keys)
        copies: list[dict[str, Any]] = answer["copies"]
        return copies

    def record(self, copies: list[dict[str, Any]]) -> None:
        self._work.step("copies.record", store_uuid=self._store_uuid, copies=copies)


class _CopyingCatalogue:
    """Register each batch of files, then copy them."""

    def __init__(self, catalogue: Any, copies: Any):
        self._catalogue, self._copies = catalogue, copies

    def begin(self, rate: float | None) -> SyncedStore:
        store: SyncedStore = self._catalogue.begin(rate)
        return store

    def record(self, files: tuple[FoundFile, ...]) -> Registered:
        done: Registered = self._catalogue.record(files)
        self._copies.after(files, done)
        return done


def preview(
    options: Mapping[str, Any], checkpoint: Callable[[], None], progress: Any
) -> dict[str, Any]:
    """Count what an import would find, without a catalogue or reading any contents."""
    from LiuXin_alpha.ingest.native_disk import register_native_disk

    return register_native_disk(
        None,
        options["disk_path"],
        ebook_extensions=options["ebook_extensions"],
        follow_symlinks=options["follow_symlinks"],
        preview_only=True,
        checkpoint=checkpoint,
        progress_callback=progress,
    ).to_dict()


def import_disk(work: Work, options: Mapping[str, Any], progress: Any = None) -> Any:
    """Register a folder's files, with managed copies or as a preview if asked."""
    from LiuXin_alpha.ingest.folder import FolderCopies, check_folder_options
    from LiuXin_alpha.ingest.native_disk import disk_root

    scan = disk_scan(options)
    choices = options["folder_options"]
    if choices is None:
        return synchronise(
            work.catalogue(scan), scan, checkpoint=work.checkpoint, progress=progress
        )
    check_folder_options(choices)
    chosen = work.step("copies.destination")["store_uuid"]
    extra = {
        "copied_assets": 0,
        "reused_copies": 0,
        "destination_store_uuid": chosen or "",
        "preview_only": bool(choices.get("preview_only", False)),
    }
    if extra["preview_only"]:
        return preview(options, work.checkpoint, progress) | extra
    catalogue = work.catalogue(scan)
    if chosen is None:
        report = synchronise(
            catalogue, scan, checkpoint=work.checkpoint, progress=progress
        )
        return report.to_dict() | extra
    root: Path = disk_root(options["disk_path"])
    copies = FolderCopies(
        _Steps(work, chosen), lambda: work.store(UUID(chosen)), root, work.checkpoint
    )

    def counted() -> dict[str, int]:
        return {"copied_assets": copies.copied, "reused_copies": copies.reused}

    def copying(event: str, report: Any, details: dict[str, Any]) -> None:
        if progress is not None:
            progress(event, report, {**details, **counted()})

    report = synchronise(
        _CopyingCatalogue(catalogue, copies),
        scan,
        checkpoint=work.checkpoint,
        progress=copying,
    )
    return report.to_dict() | extra | counted()
