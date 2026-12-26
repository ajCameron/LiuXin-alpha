"""Import a local folder without removing originals, optionally retaining managed copies.

Copying has two sides. Whoever owns the catalogue says where a copy belongs and records
that it exists. :class:`FolderCopies` moves and checks the bytes in between, and may do so
in a job which has no catalogue.
"""

from __future__ import annotations

import os
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from urllib.parse import urlparse
from urllib.request import url2pathname
from uuid import UUID

from LiuXin_alpha.storage.api import (
    Digest,
    Location,
    ReplicaMode,
    ReplicaObservation,
    ReplicaState,
    StorageError,
    StoreAlreadyExists,
    StoreNotFound,
)
from LiuXin_alpha.storage.operation_context import checked_reader
from LiuXin_alpha.storage.reconcile.file_registration import FoundFile, Registered

_FOLDER_OPTIONS = {"copy_store_uuid", "copy_root", "copy_name", "preview_only"}


def check_folder_options(options: dict[str, Any]) -> None:
    """Refuse choices this import does not understand."""
    unknown = set(options) - _FOLDER_OPTIONS
    if unknown:
        raise ValueError(f"Unknown folder import options: {sorted(unknown)}")
    if not isinstance(options.get("preview_only", False), bool):
        raise ValueError("preview_only must be a boolean")


def _local_root(value: str) -> Path | None:
    parsed = urlparse(value)
    if os.name == "nt" and len(parsed.scheme) == 1:
        return Path(value).expanduser().resolve()  # That is a drive, not a scheme.
    if parsed.scheme == "file" and parsed.netloc not in ("", "localhost"):
        raise ValueError("A local destination cannot use a remote file URI")
    if parsed.scheme not in ("", "file"):
        return None
    path = url2pathname(parsed.path) if parsed.scheme else value
    return Path(path).expanduser().resolve()


def _separate_roots(source: Path, destination: Path) -> None:
    if source.is_relative_to(destination) or destination.is_relative_to(source):
        raise ValueError("Source and destination folders must not overlap")


def chosen_store(manager: Any, options: dict[str, Any]) -> UUID | None:
    """Find the Store these choices name, whether it existed or was made for them."""
    if options.get("copy_store_uuid"):
        return UUID(str(options["copy_store_uuid"]))
    if options.get("copy_root"):
        root = _local_root(str(options["copy_root"]))
        for configuration in manager.iter_store_configurations():
            if _local_root(configuration.store_root_uri) == root:
                return UUID(str(configuration.store_uuid))
    return None


def prepare_destination(
    manager: Any, source: Path, options: dict[str, Any], *, resumed: bool = False
) -> UUID | None:
    """Check or create the Store for managed copies.

    A resumed import finds the new Store its earlier attempt created, copies and all.
    """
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
        if resumed and (created := chosen_store(manager, options)) is not None:
            return created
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


class CopySteps(Protocol):
    """What the catalogue's owner does for a copy."""

    def plan(self, keys: list[str]) -> list[dict[str, Any]]:
        """Say where each registered file's copy is, or belongs."""

    def record(self, copies: list[dict[str, Any]]) -> None:
        """Record what was found at some copies, all together."""


def plan_copies(
    manager: Any, store_ref: UUID, destination: UUID, keys: list[str]
) -> list[dict[str, Any]]:
    """Say where each registered file's copy is, or belongs."""
    plans = []
    for key in keys:
        asset, existing, location = manager.plan_replica_copy(
            Location(store_ref, key), destination
        )
        plans.append(
            {
                "key": key,
                "asset_id": int(asset.digital_asset_id),
                "exists": existing is not None,
                "copy_key": location.key,
            }
        )
    return plans


def record_copies(
    manager: Any, destination: UUID, copies: list[dict[str, Any]]
) -> None:
    """Record what was found at some copies."""
    for copy in copies:
        sha256 = copy["sha256"]
        asset = manager.get_digital_asset_record(copy["asset_id"])
        if copy["state"] == ReplicaState.VERIFIED.value and (
            copy["size"] != asset.size_bytes
            or Digest("sha256", sha256) not in asset.digests
        ):
            raise ValueError("A verified copy must match its Digital Asset")
        manager.record_replica_copy(
            copy["asset_id"],
            Location(destination, copy["copy_key"]),
            ReplicaObservation(
                ReplicaState(copy["state"]),
                observed_size_bytes=copy["size"],
                observed_digests=() if sha256 is None else (Digest("sha256", sha256),),
                checked_at=datetime.now(UTC),
                failure_reason=copy["problem"],
            ),
        )


class FolderCopies:
    """Copy registered files into a managed Store, and check every copy by reading it.

    A copy which exists and still matches is kept. A copy left by an interrupted attempt,
    which nothing recorded, is found at the same address and used if it matches.
    """

    def __init__(
        self,
        steps: CopySteps,
        store: Callable[[], Any],
        source: Path,
        checkpoint: Callable[[], None],
    ):
        self._steps, self._store = steps, store
        self._source, self._checkpoint = source, checkpoint
        self._done: set[int] = set()
        self.copied = self.reused = 0

    def after(self, files: tuple[FoundFile, ...], recorded: Registered) -> None:
        """Copy files which have just been registered; a failure is that file's error."""
        for found in files:
            if found.key in recorded.failed:
                continue
            self._checkpoint()
            try:
                self._copy(found)
            except (OSError, StorageError, ValueError) as error:
                recorded.errors.append(f"{found.key}: {type(error).__name__}: {error}")

    def _copy(self, found: FoundFile) -> None:
        plan = self._steps.plan([found.key])[0]
        if plan["asset_id"] in self._done:
            return
        store = self._store()
        if plan["exists"]:
            finding = self._inspect(store, plan, found)
            self._steps.record([finding])
            if finding["state"] == ReplicaState.VERIFIED.value:
                self.reused += 1
                self._done.add(plan["asset_id"])
                return
            # That copy is now known to be bad, so the owner allocates another.
            plan = self._steps.plan([found.key])[0]
            if plan["exists"]:
                raise ValueError("An existing managed copy could not be verified")
        assert found.sha256 is not None
        location = store.location(plan["copy_key"])
        with (self._source / found.key).open("rb") as source:
            try:
                store.put(
                    location,
                    checked_reader(source),
                    expected_size=found.size,
                    expected_digest=Digest("sha256", found.sha256),
                )
            except StoreAlreadyExists:
                pass  # An interrupted attempt may have left it; the check decides.
        finding = self._inspect(store, plan, found)
        if finding["state"] != ReplicaState.VERIFIED.value:
            raise ValueError(f"Managed copy did not verify: {finding['problem']}")
        self._steps.record([finding])
        self.copied += 1
        self._done.add(plan["asset_id"])

    def _inspect(
        self, store: Any, plan: dict[str, Any], found: FoundFile
    ) -> dict[str, Any]:
        """Read a copy back and compare it with the file it should equal."""
        finding = {
            "asset_id": plan["asset_id"],
            "copy_key": plan["copy_key"],
            "size": None,
            "sha256": None,
        }
        location = store.location(plan["copy_key"])
        try:
            finding["size"] = store.stat(location).size
            finding["sha256"] = store.compute_digest(location, "sha256").value
        except StoreNotFound as error:
            return finding | {"state": "missing", "problem": str(error) or "missing"}
        except StorageError as error:
            return finding | {
                "state": "unavailable",
                "problem": str(error) or type(error).__name__,
            }
        if (finding["size"], finding["sha256"]) == (found.size, found.sha256):
            return finding | {"state": "verified", "problem": None}
        return finding | {"state": "corrupt", "problem": "copy differs from its source"}
