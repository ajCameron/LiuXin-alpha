"""Import a local folder without removing originals, optionally retaining managed copies."""

from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse
from uuid import UUID

from LiuXin_alpha.ingest.native_disk import register_native_disk
from LiuXin_alpha.storage.api import ReplicaMode, ReplicaState
from LiuXin_alpha.storage.workflows.recreation import restore_asset


def _local_root(value: str) -> Path | None:
    parsed = urlparse(value)
    if parsed.scheme == "file" and parsed.netloc not in ("", "localhost"):
        raise ValueError("A local destination cannot use a remote file URI")
    if parsed.scheme not in ("", "file"):
        return None
    return Path(unquote(parsed.path) if parsed.scheme else value).expanduser().resolve()


def _separate_roots(source: Path, destination: Path) -> None:
    if source.is_relative_to(destination) or destination.is_relative_to(source):
        raise ValueError("Source and destination folders must not overlap")


def prepare_destination(manager: Any, source: Path, options: dict) -> UUID | None:
    reference = options.get("copy_store_uuid")
    new_root = options.get("copy_root")
    if reference and new_root:
        raise ValueError("Choose an existing store or a new destination, not both")
    if options.get("preview_only") and (reference or new_root):
        raise ValueError("Preview cannot create or copy into a store")
    if new_root:
        root = _local_root(str(new_root))
        if root is None:
            raise ValueError("New destinations must be local folders")
        _separate_roots(source, root)
        if root.exists() and (not root.is_dir() or any(root.iterdir())):
            raise ValueError("A new managed store requires an empty or new folder")
        for configuration in manager.iter_store_configurations():
            configured_root = _local_root(configuration.store_root_uri)
            if configured_root is not None:
                _separate_roots(configured_root, root)
        name = str(options.get("copy_name") or root.name).strip()
        if not name:
            raise ValueError("Destination store needs a name")
        root.mkdir(parents=True, exist_ok=True)
        return manager.add_store(name, "filesystem", root, read_only=False).store_uuid
    if not reference:
        return None
    destination = UUID(str(reference))
    configuration = manager.get_store_configuration(destination)
    if (
        configuration.read_only
        or ReplicaMode.ACTIVE not in configuration.supported_replica_modes
    ):
        raise ValueError("Destination must allow writable active replicas")
    root = _local_root(configuration.store_root_uri)
    if root is not None:
        _separate_roots(source, root)
    status = manager.get_store(destination).status(refresh=True)
    if not status.available or not status.writable:
        raise ValueError("Destination store is unavailable or not writable")
    return destination


def import_folder(library: Any, *, folder_options: dict, **scan_options) -> dict:
    unknown = set(folder_options) - {
        "copy_store_uuid",
        "copy_root",
        "copy_name",
        "preview_only",
    }
    if unknown:
        raise ValueError(f"Unknown folder import options: {sorted(unknown)}")
    if not isinstance(folder_options.get("preview_only", False), bool):
        raise ValueError("preview_only must be a boolean")
    source = Path(scan_options["disk_path"]).expanduser().resolve(strict=True)
    if not source.is_dir():
        raise NotADirectoryError(source)
    manager = library.storage
    destination = prepare_destination(manager, source, folder_options)
    copied = 0
    reused = 0
    completed = set()
    checkpoint = scan_options["checkpoint"]
    progress = scan_options.pop("progress_callback", None)

    def retain_copy(event, report, details):
        nonlocal copied, reused
        if event != "registered" or destination is None:
            return
        checkpoint()
        asset_id = details["asset_id"]
        if asset_id in completed:
            return
        for replica in manager.iter_replica_records(
            digital_asset_id=asset_id, store_ref=destination, mode=ReplicaMode.ACTIVE
        ):
            if replica.observation.state in (
                ReplicaState.PRESENT,
                ReplicaState.UNVERIFIED,
                ReplicaState.VERIFIED,
            ):
                manager.verify_replica(replica.replica_id)
                if (
                    manager.get_replica_record(replica.replica_id).observation.state
                    is ReplicaState.VERIFIED
                ):
                    reused += 1
                    completed.add(asset_id)
                    return
        restore_asset(
            manager,
            asset_id,
            destination=destination,
            source_replica_id=details["replica_id"],
            checkpoint=checkpoint,
        )
        copied += 1
        completed.add(asset_id)

    def report_progress(event, report, details):
        retain_copy(event, report, details)
        if progress is not None:
            progress(
                event,
                report,
                {**details, "copied_assets": copied, "reused_copies": reused},
            )

    report = register_native_disk(
        library,
        **scan_options,
        preview_only=bool(folder_options.get("preview_only", False)),
        progress_callback=report_progress,
    ).to_dict()
    report.update(
        copied_assets=copied,
        reused_copies=reused,
        destination_store_uuid=str(destination) if destination else "",
        preview_only=bool(folder_options.get("preview_only", False)),
    )
    return report
