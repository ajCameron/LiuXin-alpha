"""Register local files as native Digital Assets and unmanaged Replicas."""

from __future__ import annotations

import dataclasses
import hashlib
import os
import time
from collections.abc import Callable, Iterable
from pathlib import Path, PurePosixPath
from typing import Any
from uuid import UUID

from LiuXin_alpha_plugins.api.storage.models import Digest, Location

from LiuXin_alpha.constants.file_extensions import BOOK_EXTENSIONS
from LiuXin_alpha.storage.api.errors import StoragePreconditionFailed
from LiuXin_alpha.storage.api.storage_manager_api import (
    DigitalAssetMetadata,
    ReplicaMode,
)
from LiuXin_alpha.storage.operation_context import checkpoint as interruption
from LiuXin_alpha.storage.reconcile.file_registration import FoundFile, Registered


@dataclasses.dataclass
class NativeDiskReport:
    """Report incremental registrations; errors retain earlier committed evidence."""

    store_uuid: str
    store_root_uri: str
    store_name: str = ""
    scanned_files: int = 0
    ebook_candidates: int = 0
    inserted_assets: int = 0
    inserted_replicas: int = 0
    reused_replicas: int = 0
    skipped_files: int = 0
    candidate_bytes: int = 0
    duration_seconds: float = 0.0
    errors: list[str] = dataclasses.field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return dataclasses.asdict(self)


ProgressCallback = Callable[[str, NativeDiskReport, dict[str, object]], None]


def disk_root(disk_path: str | os.PathLike[str]) -> Path:
    """Resolve an existing directory to register."""
    root = Path(disk_path).expanduser().resolve(strict=True)
    if not root.is_dir():
        raise NotADirectoryError(root)
    return root


def find_disk_store(manager: Any, root: Path) -> UUID | None:
    """Find the one Store at this root, if there is one."""
    matching = [
        store
        for store in manager.iter_stores()
        if manager.get_store_configuration(store.store_ref).store_root_uri
        in (str(root), root.as_uri())
    ]
    if len(matching) > 1:
        raise ValueError(
            "Multiple Stores name this disk root; reconcile their identities first"
        )
    return UUID(str(matching[0].store_ref)) if matching else None


def declare_disk_store(
    manager: Any, root: Path, store_name: str | None
) -> tuple[UUID, str]:
    """Find the Store at this root, or add it read-only; return its identity and name."""
    store_ref = find_disk_store(manager, root)
    if store_ref is None:
        store_ref = manager.add_store(
            store_name or root.name or "Disk",
            "filesystem",
            root,
            read_only=True,
            modes=(ReplicaMode.UNMANAGED,),
        ).store_uuid
    return store_ref, manager.get_store_configuration(store_ref).store_name


def measure_file(path: Path, key: str) -> FoundFile:
    """Hash one file here, refusing it if it changes meanwhile."""
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
            interruption()
    after = path.stat()
    if (before.st_size, before.st_mtime_ns, before.st_ino) != (
        after.st_size,
        after.st_mtime_ns,
        after.st_ino,
    ):
        raise StoragePreconditionFailed("Source changed while hashing")
    return FoundFile(
        key,
        str(path),
        after.st_size,
        after.st_mtime_ns // 1_000_000,
        digest.hexdigest(),
    )


def record_disk_files(
    manager: Any, store_ref: UUID, files: Iterable[FoundFile], *, source_label: str
) -> Registered:
    """Record measured files as Digital Assets and Replicas, without reading them.

    Joins the caller's transaction. One file which cannot be recorded, such as changed
    bytes at a claimed key, is reported and leaves nothing behind.
    """
    done = Registered()
    for found in files:
        try:
            assert found.sha256 is not None
            _, _, asset_created, replica_created = manager.register_observed_location(
                Location(store_ref, found.key),
                size_bytes=found.size,
                digests=(Digest("sha256", found.sha256),),
                metadata=DigitalAssetMetadata(
                    original_name=PurePosixPath(found.key).name,
                    attributes=(("source", source_label),),
                ),
            )
        except Exception as exc:
            done.refuse(found, f"{found.key}: {type(exc).__name__}: {exc}")
            continue
        done.assets += int(asset_created)
        done.inserted += int(replica_created)
        done.unchanged += int(not replica_created)
    return done


def count_into(report: NativeDiskReport) -> Callable[[Registered], None]:
    """Add each recorded batch to a scan's running report."""

    def counted(done: Registered) -> None:
        report.inserted_assets += done.assets
        report.inserted_replicas += done.inserted
        report.reused_replicas += done.unchanged
        report.errors.extend(done.errors)

    return counted


def scan_disk(
    report: NativeDiskReport,
    root: Path,
    visit: Callable[[Path, str], FoundFile | None],
    *,
    accept: Callable[[FoundFile], None] = lambda found: None,
    ebook_extensions: Iterable[str] | None = None,
    follow_symlinks: bool = False,
    preview_only: bool = False,
    checkpoint: Callable[[], None] = lambda: None,
    progress_callback: ProgressCallback | None = None,
) -> NativeDiskReport:
    """Visit each candidate file below ``root``, using no catalogue.

    What ``visit`` raises is that file's error, and the scan goes on, up to a hundred.
    What it returns goes to ``accept``, whose failure ends the scan.
    Symlinks never escape the root and directory cycles are skipped.
    """
    extensions = {
        str(value).strip().lower().lstrip(".")
        for value in (BOOK_EXTENSIONS if ebook_extensions is None else ebook_extensions)
    }
    visited = set()

    def scan_error(error: OSError) -> None:
        report.errors.append(f"Scan failed: {error}")

    for directory, directories, files in os.walk(
        root, followlinks=follow_symlinks, onerror=scan_error
    ):
        checkpoint()
        directory_path = Path(directory)
        resolved = directory_path.resolve()
        stat = resolved.stat()
        identity = stat.st_dev, stat.st_ino
        if not resolved.is_relative_to(root) or identity in visited:
            directories[:] = []
            continue
        visited.add(identity)
        directories[:] = sorted(
            name
            for name in directories
            if follow_symlinks or not (directory_path / name).is_symlink()
        )
        for name in sorted(files):
            checkpoint()
            path = directory_path / name
            report.scanned_files += 1
            if (
                path.is_symlink() and not follow_symlinks
            ) or path.suffix.lower().lstrip(".") not in extensions:
                report.skipped_files += 1
                continue
            report.ebook_candidates += 1
            found = None
            try:
                if not path.resolve(strict=True).is_relative_to(root):
                    raise ValueError("File resolves outside the declared disk root")
                if not path.is_file():
                    raise ValueError("Candidate is not a regular file")
                report.candidate_bytes += path.stat().st_size
                if preview_only:
                    continue
                found = visit(path, path.relative_to(root).as_posix())
            except Exception as exc:
                report.errors.append(
                    f"{path.relative_to(root)}: {type(exc).__name__}: {exc}"
                )
            if found is not None:
                accept(found)
            if len(report.errors) >= 100:
                return report
            if progress_callback is not None:
                progress_callback("file", report, {"path": str(path)})
    return report


def register_native_disk(
    library: Any,
    disk_path: str | os.PathLike[str],
    *,
    store_name: str | None = None,
    ebook_extensions: Iterable[str] | None = None,
    source_label: str = "native_disk_import",
    compute_hash: bool = True,
    follow_symlinks: bool = False,
    attach_store_links: bool = True,
    refresh_storage_manager: bool = True,
    preview_only: bool = False,
    checkpoint: Callable[[], None] = lambda: None,
    progress_callback: ProgressCallback | None = None,
) -> NativeDiskReport:
    """Hash existing bytes through StorageManager, without copying or deleting files.

    Native identity always requires SHA-256 and a Replica location. Each accepted
    location is independently durable. Repeating a scan reuses the same Asset and
    Replica; changed bytes at a claimed location require explicit reconciliation.
    Symlinks never escape the root and directory cycles are skipped.
    Preview counts candidates and bytes without registering Stores or reading file
    contents. A registered progress event includes the Asset and Replica IDs.
    """
    started = time.monotonic()
    if not compute_hash or not attach_store_links:
        raise ValueError(
            "Native disk registration requires hashes and Replica locations"
        )
    root = disk_root(disk_path)
    checkpoint()
    manager: Any = None if preview_only else library.storage
    store_ref, name = (
        (None, root.name)
        if preview_only
        else declare_disk_store(manager, root, store_name)
    )
    report = NativeDiskReport(
        "" if store_ref is None else str(store_ref), root.as_uri(), name
    )

    def adopt(path: Path, key: str) -> None:
        result = manager.adopt_location(
            Location(UUID(str(store_ref)), key),
            metadata=DigitalAssetMetadata(
                original_name=path.name, attributes=(("source", source_label),)
            ),
            replica_mode=ReplicaMode.UNMANAGED,
        )
        report.inserted_assets += int(result.asset_created)
        report.inserted_replicas += int(result.replica_created)
        report.reused_replicas += int(not result.replica_created)
        if progress_callback is not None:
            progress_callback(
                "registered",
                report,
                {
                    "path": str(path),
                    "asset_id": result.asset_record.digital_asset_id,
                    "replica_id": result.replica_record.replica_id,
                },
            )

    scan_disk(
        report,
        root,
        adopt,
        ebook_extensions=ebook_extensions,
        follow_symlinks=follow_symlinks,
        preview_only=preview_only,
        checkpoint=checkpoint,
        progress_callback=progress_callback,
    )
    report.duration_seconds = time.monotonic() - started
    return report
