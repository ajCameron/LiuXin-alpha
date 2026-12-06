"""Persist non-secret source configurations and reopen them in independent workers."""

import hashlib
import json
import os
import sqlite3
import tempfile
import uuid
from collections.abc import Callable, Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from liuxin_alpha_plugins.providers.api import (
    ProviderAPI,
    ProviderUnavailable,
    ProviderUnsupported,
)
from liuxin_alpha_plugins.providers.api.models import token
from liuxin_alpha_plugins.providers.registry import ProviderRegistry
from liuxin_alpha_plugins.secret_references import (
    validate_secret_references as _validate_options,
)

if TYPE_CHECKING:
    from liuxin_alpha_plugins.preferences import CapturedPluginPreferences

from .provider_host import (
    load_provider_plugin,
    open_provider_factory,
    standalone_preferences,
)

_UNSPECIFIED = object()


def atomic_json(path: Path, value: object) -> None:
    """Publish a small state document without exposing an incomplete replacement."""
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix=".provider-", dir=path.parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(
                value, stream, sort_keys=True, ensure_ascii=False, allow_nan=False
            )
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if hasattr(os, "O_DIRECTORY"):
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    finally:
        Path(temporary).unlink(missing_ok=True)


def read_json(path: Path, *, limit: int = 65536) -> dict[str, Any]:
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    if len(raw) > limit:
        raise ValueError("Provider state document is oversized.")
    result = json.loads(raw)
    if not isinstance(result, dict):
        raise ValueError("Provider state must be a JSON object.")
    return result


@dataclass(frozen=True, slots=True)
class SourceConfiguration:
    """Stable managed identity plus a content revision; no credential values."""

    provider_id: str
    plugin: str
    revision: str
    options: Mapping[str, object] = field(repr=False)
    snapshot: str | None = None


class ProviderSources:
    """Application-owned component directory, deliberately outside job preferences.

    Writers publish immutable configuration revisions. Jobs pin those revisions;
    changing an active source never silently changes an existing job's settings.
    Snapshots are retained until an explicit administrative cleanup is introduced.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        admission: Callable[[str, str], None] | None = None,
    ) -> None:
        self.directory = Path(directory).resolve()
        self.admission = admission

    @contextmanager
    def publication_lock(self) -> Generator[None]:
        """Serialize every source/profile pointer writer, including direct API users."""
        self.directory.mkdir(parents=True, exist_ok=True)
        connection = sqlite3.connect(
            self.directory / ".configuration-lock.sqlite", timeout=30
        )
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield
            connection.commit()
        finally:
            connection.close()

    def retain(
        self, provider_id: str, plugin: str, options: Mapping[str, object]
    ) -> SourceConfiguration:
        """Retain an immutable revision without selecting it or changing a profile."""
        token(provider_id, "provider_id")
        token(plugin, "plugin")
        copied = json.loads(json.dumps(dict(options), allow_nan=False))
        _validate_options(copied)
        if len(json.dumps(copied).encode()) > 32768:
            raise ValueError("Managed provider options are oversized.")
        document = {
            "version": 1,
            "provider_id": provider_id,
            "plugin": plugin,
            "options": copied,
        }
        revision = hashlib.sha256(
            json.dumps(document, sort_keys=True).encode()
        ).hexdigest()
        document["revision"] = revision
        atomic_json(
            self.directory / provider_id / "configurations" / f"{revision}.json",
            document,
        )
        return self.get(provider_id, revision)

    def configure(
        self,
        provider_id: str,
        plugin: str,
        options: Mapping[str, object],
        *,
        expected_revision: str | None | object = _UNSPECIFIED,
    ) -> SourceConfiguration:
        """Replace options in the selected profile, retaining its canonical history."""
        config = self.retain(provider_id, plugin, options)
        base = self.directory / provider_id
        with self.publication_lock():
            try:
                current = self.get(provider_id).revision
            except FileNotFoundError:
                current = None
            if expected_revision is not _UNSPECIFIED and current not in (
                expected_revision,
                config.revision,
            ):
                raise ValueError("Provider configuration revision changed.")
            if (base / "profiles.json").exists() or (
                base / "profiles-adopted.json"
            ).exists():
                from .management.preference_profiles import update_selected

                update_selected(base, config.revision)
            else:
                atomic_json(base / "active.json", {"revision": config.revision})
        return config

    def get(
        self, provider_id: str, revision: str | None = None, snapshot: str | None = None
    ) -> SourceConfiguration:
        token(provider_id, "provider_id")
        base = self.directory / provider_id
        if revision is None:
            if (base / "profiles.json").exists() or (
                base / "profiles-adopted.json"
            ).exists():
                from .management.preference_profiles import read_index

                index = read_index(base)
                revision = index["profiles"][index["selected"]]["revision"]
                if revision is None:
                    raise FileNotFoundError(
                        "Provider profile has no configuration revision."
                    )
            else:
                revision = read_json(base / "active.json")["revision"]
        if (
            not isinstance(revision, str)
            or len(revision) != 64
            or any(c not in "0123456789abcdef" for c in revision)
        ):
            raise ValueError("Invalid managed configuration revision.")
        value = read_json(base / "configurations" / f"{revision}.json")
        payload = {k: v for k, v in value.items() if k != "revision"}
        if (
            value.get("version") != 1
            or value.get("provider_id") != provider_id
            or hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()
            != revision
        ):
            raise ProviderUnavailable("Managed source configuration changed.")
        if not isinstance(value.get("options"), dict):
            raise ProviderUnavailable("Managed source options are invalid.")
        _validate_options(value["options"])
        if snapshot is None:
            pointer = base / "snapshots" / revision / "active.json"
            if pointer.exists():
                snapshot = read_json(pointer)["snapshot"]
        if snapshot is not None:
            token(snapshot, "snapshot")
            if snapshot in (".", ".."):
                raise ValueError("Invalid snapshot identity.")
        return SourceConfiguration(
            provider_id, value["plugin"], revision, value["options"], snapshot
        )

    def _options(
        self, config: SourceConfiguration, effective: Mapping[str, object] | None = None
    ) -> dict[str, object]:
        result = dict(config.options if effective is None else effective)
        for name in tuple(result):
            if name.endswith("_env"):
                variable = str(result.pop(name))
                if variable not in os.environ:
                    raise ProviderUnavailable(
                        "Configured provider credential is unavailable."
                    )
                result[name[:-4]] = os.environ[variable]
        if config.snapshot is not None:
            result["catalogue"] = str(
                self.directory
                / config.provider_id
                / "snapshots"
                / config.revision
                / (config.snapshot + ".sqlite")
            )
        if config.plugin == "opds":
            result["state_path"] = str(
                self.directory
                / config.provider_id
                / "opds"
                / (config.revision + ".sqlite")
            )
        return result

    @contextmanager
    def open(
        self,
        provider_id: str,
        revision: str | None = None,
        snapshot: str | None = None,
        *,
        preferences: Mapping[str, Any] | CapturedPluginPreferences | None = None,
    ) -> Generator[ProviderAPI]:
        config = self.get(provider_id, revision, snapshot)
        if self.admission is not None:
            self.admission(config.plugin, provider_id)
        try:
            captured = self._preferences(config, preferences)
            spec = load_provider_plugin(config.plugin)
            options = self._options(config, captured.snapshot().values)
            with open_provider_factory(
                spec, provider_id, options, captured
            ) as provider:
                ProviderRegistry((provider,))
                if provider.description.provider_id != provider_id:
                    raise ProviderUnavailable(
                        "Provider factory returned a different instance."
                    )
                if self.admission is None:
                    yield provider
                else:
                    from functools import partial

                    from liuxin_alpha_plugins.providers.guarded import GuardedProvider

                    yield GuardedProvider(
                        provider, partial(self.admission, config.plugin, provider_id)
                    )
        except KeyError, OSError, ValueError:
            raise ProviderUnavailable(
                "Managed provider could not be opened; inspect its configuration."
            ) from None

    def _preferences(
        self,
        config: SourceConfiguration,
        document: Mapping[str, Any] | CapturedPluginPreferences | None,
    ) -> CapturedPluginPreferences:
        from liuxin_alpha_plugins.preferences import (
            CapturedPluginPreferences,
            PreferenceError,
        )

        from .management.models import plugin_id

        if document is None:
            return standalone_preferences(
                config.plugin,
                config.provider_id,
                config.options,
                revision=config.revision,
            )
        captured = (
            document
            if isinstance(document, CapturedPluginPreferences)
            else CapturedPluginPreferences(document)
        )
        if (
            captured.scope.contribution != plugin_id("provider", config.plugin)
            or captured.scope.instance != config.provider_id
            or captured.snapshot().revision != config.revision
        ):
            raise PreferenceError(
                "Captured settings do not match the pinned provider revision."
            )
        return captured

    def refresh(
        self,
        provider_id: str,
        revision: str | None = None,
        *,
        operation_id: str | None = None,
        preferences: Mapping[str, Any] | CapturedPluginPreferences | None = None,
        check: Callable[[], None] = lambda: None,
    ) -> dict[str, Any]:
        check()
        config = self.get(provider_id, revision)
        if self.admission is not None:
            self.admission(config.plugin, provider_id)
        captured = self._preferences(config, preferences)
        settings_revision = (
            captured.snapshot().fingerprint() if preferences is not None else None
        )
        spec = load_provider_plugin(config.plugin)
        if spec.refresh is None and spec.context_refresh is None:
            raise ProviderUnsupported("This source has no snapshot refresh operation.")
        destination = self.directory / provider_id / "snapshots" / config.revision
        destination.mkdir(parents=True, exist_ok=True)
        snapshot = uuid.uuid4().hex if operation_id is None else operation_id
        token(snapshot, "operation_id")
        path = destination / f"{snapshot}.sqlite"
        receipt_path = destination / f"{snapshot}.json"
        pointer_path = destination / "active.json"
        if receipt_path.exists():
            receipt = read_json(receipt_path)
            if receipt.get("settings_revision") != settings_revision:
                raise ProviderUnavailable(
                    "Refresh settings differ from the retained operation receipt."
                )
            if not path.is_file():
                raise ProviderUnavailable(
                    "Refreshed snapshot is missing; recovery requires review."
                )
            current = (
                read_json(pointer_path).get("snapshot")
                if pointer_path.exists()
                else None
            )
            if current == receipt.get("previous_snapshot"):
                atomic_json(pointer_path, receipt)
            return receipt
        previous = (
            read_json(pointer_path).get("snapshot") if pointer_path.exists() else None
        )
        try:
            options = self._options(config, captured.snapshot().values)
            if spec.context_refresh is not None:
                content_revision = spec.context_refresh(
                    provider_id, options, path, check, captured
                )
            else:
                assert spec.refresh is not None
                content_revision = spec.refresh(provider_id, options, path, check)
            if (
                not path.is_file()
                or not isinstance(content_revision, str)
                or not content_revision
            ):
                raise ProviderUnavailable(
                    "Refresh did not produce a snapshot and content revision."
                )
            receipt = {
                "provider_id": provider_id,
                "configuration_revision": config.revision,
                "snapshot": snapshot,
                "content_revision": content_revision,
                "previous_snapshot": previous,
            }
            if settings_revision is not None:
                receipt["settings_revision"] = settings_revision
            check()
            atomic_json(receipt_path, receipt)
            atomic_json(destination / "active.json", receipt)
        except BaseException:
            if not receipt_path.exists():
                path.unlink(missing_ok=True)
            raise
        return receipt
