"""Recoverable provider operations; Providers read, Storage publishes owned bytes."""

from __future__ import annotations

import base64
import hashlib
import json
from contextlib import ExitStack
from dataclasses import asdict
from pathlib import Path
from typing import Any
from uuid import UUID

from LiuXin_alpha_plugins.providers.api import ProviderAssetRef, ProviderUnavailable
from LiuXin_alpha_plugins.providers.registry import ProviderRegistry

from LiuXin_alpha.core.workflow_context import checkpoint
from LiuXin_alpha.plugins.provider_sources import (
    ProviderSources,
    atomic_json,
    read_json,
)
from LiuXin_alpha.storage.api import WriteMode


class ProviderReviewRequired(ProviderUnavailable):
    """Retain interrupted effects until an operator resolves their ambiguity."""

    code = "provider_review_required"


def configuration_fingerprint(store: Any) -> str:
    from LiuXin_alpha.core.wire import to_wire

    return hashlib.sha256(
        json.dumps(to_wire(store.configuration), sort_keys=True).encode()
    ).hexdigest()


def journal_path(directory: str, workflow_id: str) -> Path:
    if len(workflow_id) != 64 or any(c not in "0123456789abcdef" for c in workflow_id):
        raise ValueError("Invalid provider workflow identity.")
    return Path(directory) / "workflows" / (workflow_id + ".json")


def can_resume(kwargs: dict[str, Any]) -> bool:
    path = journal_path(kwargs["source_directory"], kwargs["workflow_id"])
    if not path.exists():
        return True
    state = read_json(path)
    return state.get("phase") in ("prepared", "ready", "published", "complete") or bool(
        state.get("restartable")
    )


def _verify_destination(
    store: Any, location: Any, expected: dict[str, Any]
) -> dict[str, Any]:
    info = store.stat(location)
    if not store.capabilities.conditional_read or info.version is None:
        raise ProviderReviewRequired(
            "Destination cannot pin verification to a stored version."
        )
    digest = hashlib.sha256()
    count = 0
    with store.open_read(location, if_version=info.version) as stream:
        while chunk := stream.read(1024 * 1024):
            checkpoint()
            count += len(chunk)
            if count > expected["size"]:
                raise ProviderReviewRequired(
                    "Destination differs from the retained acquisition receipt."
                )
            digest.update(chunk)
    after = store.stat(location)
    if (
        after.version != info.version
        or count != expected["size"]
        or digest.hexdigest() != expected["sha256"]
    ):
        raise ProviderReviewRequired(
            "Destination differs from the retained acquisition receipt."
        )
    return {"size": count, "sha256": digest.hexdigest(), "version": info.version}


def acquire(
    *,
    source_directory: str,
    workflow_id: str,
    provider_id: str,
    configuration_revision: str,
    snapshot: str | None,
    asset_id: str,
    store: Any,
    destination_key: str,
    store_fingerprint: str,
    expected_revision: str | None = None,
    max_bytes: int = 1024 * 1024 * 1024,
    plugin_preferences: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Stream into create-only staging, close the source, journal, then publish.

    A ready journal contains a locally computed SHA-256. Recovery re-reads a
    published destination through a version-conditioned Store read before issuing
    a receipt. It proves the bytes at the target, not which process created them.
    Partial source transfers restart at byte zero only with recorded version or
    strong digest evidence; this function never appends to an unknown prefix.
    """
    path = journal_path(source_directory, workflow_id)
    identity = {
        "workflow_id": workflow_id,
        "provider_id": provider_id,
        "configuration_revision": configuration_revision,
        "snapshot": snapshot,
        "asset_id": asset_id,
        "destination_key": destination_key,
        "store_fingerprint": store_fingerprint,
        "expected_revision": expected_revision,
        "max_bytes": max_bytes,
    }
    if plugin_preferences is not None:
        from LiuXin_alpha_plugins.preferences import PreferenceSnapshot

        identity["settings_revision"] = PreferenceSnapshot(
            plugin_preferences
        ).fingerprint()
    if configuration_fingerprint(store) != store_fingerprint:
        raise ProviderReviewRequired("Destination Store configuration changed.")
    if not (
        store.capabilities.create
        and store.capabilities.atomic_publish
        and store.capabilities.conditional_read
    ):
        raise ProviderUnavailable(
            "Acquisition requires create-only, atomic publication and conditional reads."
        )
    location = store.location(destination_key)
    state: dict[str, Any] = (
        read_json(path)
        if path.exists()
        else {"identity": identity, "phase": "prepared"}
    )
    if state.get("identity") != identity:
        raise ProviderReviewRequired(
            "Acquisition identity differs from its retained journal."
        )
    if state["phase"] in ("ready", "published", "complete") and store.exists(location):
        observed = _verify_destination(store, location, state["local"])
        state.update(phase="complete", destination=observed)
        atomic_json(path, state)
        return {
            "state": "complete",
            "workflow_id": workflow_id,
            "source": state["source"],
            "local": observed,
            "store_uuid": str(store.configuration.store_uuid),
            "key": destination_key,
            "reconciled": True,
        }
    if state["phase"] == "complete":
        raise ProviderReviewRequired("Previously acquired destination is now missing.")
    if store.exists(location):
        raise ProviderReviewRequired(
            "Destination already exists; acquisition never overwrites it."
        )
    if state["phase"] != "prepared" and not state.get("restartable"):
        raise ProviderReviewRequired(
            "Interrupted source has no stable version evidence; review and resubmit explicitly."
        )
    atomic_json(path, state)
    checkpoint()
    sources = ProviderSources(Path(source_directory))
    with ExitStack() as reading:
        provider = reading.enter_context(
            sources.open(
                provider_id,
                configuration_revision,
                snapshot,
                preferences=plugin_preferences,
            )
        )
        source = reading.enter_context(
            ProviderRegistry((provider,)).open_asset(
                ProviderAssetRef(provider_id, asset_id)
            )
        )
        advertised = source.asset
        if expected_revision is not None and advertised.revision != expected_revision:
            raise ProviderReviewRequired("Selected source asset revision changed.")
        facts = {
            "ref": asdict(advertised.ref),
            "record_ref": asdict(advertised.record_ref),
            "revision": advertised.revision,
            "snapshot_id": provider.description.snapshot_id,
            "size_bytes": advertised.size_bytes,
            "digests": [asdict(d) for d in advertised.digests],
            "roles": list(advertised.roles),
        }
        if state.get("source") is not None and facts != state["source"]:
            raise ProviderReviewRequired(
                "Source evidence changed since the interrupted acquisition."
            )
        if advertised.size_bytes is not None and advertised.size_bytes > max_bytes:
            raise ProviderUnavailable(
                "Advertised asset exceeds the acquisition byte budget."
            )
        supported = {"sha256", "sha512", "sha1", "md5"}
        expected: dict[str, bytes] = {}
        for value in advertised.digests:
            if value.algorithm not in supported or value.encoding not in (
                "hex",
                "base64",
            ):
                continue
            try:
                digest = (
                    bytes.fromhex(value.value)
                    if value.encoding == "hex"
                    else base64.b64decode(value.value, validate=True)
                )
            except ValueError:
                raise ProviderUnavailable(
                    "Source advertised an invalid digest."
                ) from None
            if (
                len(digest) != hashlib.new(value.algorithm).digest_size
                or value.algorithm in expected
                and expected[value.algorithm] != digest
            ):
                raise ProviderUnavailable(
                    "Source advertised inconsistent digest evidence."
                )
            expected[value.algorithm] = digest
        restartable = advertised.revision is not None or any(
            a in expected for a in ("sha256", "sha512")
        )
        state.update(phase="transferring", source=facts, restartable=restartable)
        atomic_json(path, state)
        hashers = {name: hashlib.new(name) for name in {"sha256", *expected}}
        count = 0
        with store.begin_write(
            location, mode=WriteMode.CREATE_ONLY, expected_size=advertised.size_bytes
        ) as session:
            while chunk := source.reader.read(min(1024 * 1024, max_bytes - count + 1)):
                checkpoint()
                count += len(chunk)
                if (
                    count > max_bytes
                    or advertised.size_bytes is not None
                    and count > advertised.size_bytes
                ):
                    raise ProviderUnavailable(
                        "Source exceeds its advertised size or byte budget."
                    )
                for hasher in hashers.values():
                    hasher.update(chunk)
                remaining = chunk
                while remaining:
                    accepted = session.write(remaining)
                    if type(accepted) is not int or not 0 < accepted <= len(remaining):
                        raise ProviderUnavailable(
                            "Destination made invalid write progress."
                        )
                    remaining = remaining[accepted:]
            if advertised.size_bytes is not None and count != advertised.size_bytes:
                raise ProviderUnavailable("Source asset was truncated.")
            if any(hashers[name].digest() != value for name, value in expected.items()):
                raise ProviderUnavailable("Source digest verification failed.")
            reading.close()  # Cleanup and source version checks must succeed before publication.
            state.update(
                phase="ready",
                local={"size": count, "sha256": hashers["sha256"].hexdigest()},
            )
            atomic_json(path, state)
            checkpoint()
            session.commit()
            state["phase"] = "published"
            atomic_json(path, state)
    observed = _verify_destination(store, location, state["local"])
    state.update(phase="complete", destination=observed)
    atomic_json(path, state)
    return {
        "state": "complete",
        "workflow_id": workflow_id,
        "source": facts,
        "local": observed,
        "store_uuid": str(store.configuration.store_uuid),
        "key": destination_key,
        "reconciled": False,
    }


def run_acquire(
    *,
    database_path: str,
    db_type: str,
    database_metadata: dict[str, Any] | None = None,
    database_provider: str = "python",
    store_uuid: str,
    **kwargs: Any,
) -> dict[str, Any]:
    from LiuXin_alpha.core.workflow_jobs import _open_library_services

    with _open_library_services(
        database_path=database_path,
        db_type=db_type,
        database_metadata=database_metadata,
        database_provider=database_provider,
        storage_startup_on_add=True,
    ) as services:
        store = services.library.storage.get_store(UUID(store_uuid))
        return acquire(store=store, **kwargs)


def run_refresh(
    *,
    database_path: str,
    db_type: str,
    database_metadata: dict[str, Any] | None = None,
    database_provider: str = "python",
    source_directory: str,
    workflow_id: str,
    provider_id: str,
    configuration_revision: str,
    plugin_preferences: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from LiuXin_alpha.core.workflow_jobs import _open_library_services

    with _open_library_services(
        database_path=database_path,
        db_type=db_type,
        database_metadata=database_metadata,
        database_provider=database_provider,
    ):
        checkpoint()
        result = ProviderSources(Path(source_directory)).refresh(
            provider_id,
            configuration_revision,
            operation_id=workflow_id,
            preferences=plugin_preferences,
            check=checkpoint,
        )
        return {"state": "complete", **result}
