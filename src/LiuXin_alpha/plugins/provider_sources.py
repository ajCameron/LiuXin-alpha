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
from typing import Any
from urllib.parse import parse_qsl, urlsplit

from LiuXin_alpha.providers.api import (
    ProviderAPI,
    ProviderUnavailable,
    ProviderUnsupported,
)
from LiuXin_alpha.providers.api.models import token
from LiuXin_alpha.providers.registry import ProviderRegistry

from .provider_host import load_provider_plugin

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


def _validate_options(options: dict[str, Any]) -> None:
    for key, value in options.items():
        if not isinstance(key, str):
            raise ValueError("Provider option names must be strings.")
        lowered = key.lower()
        secret = any(
            word in lowered
            for word in (
                "password",
                "secret",
                "api_key",
                "authorization",
                "access_token",
                "credential",
                "cookie",
                "token",
            )
        )
        if secret and not key.endswith("_env"):
            raise ValueError(
                "Managed provider credentials must use environment references."
            )
        if key.endswith("_env"):
            if (
                not isinstance(value, str)
                or not value
                or not value.replace("_", "a").isalnum()
                or value[0].isdigit()
            ):
                raise ValueError(
                    "Credential reference must name an environment variable."
                )
        elif isinstance(value, dict):
            _validate_options(value)
        elif isinstance(value, list):
            for item in value:
                _validate_options({"item": item})
        elif isinstance(value, str) and value.startswith(("http:", "https:")):
            parsed = urlsplit(value)
            search_template = (
                key == "search_url"
                and value.count("{searchTerms}") == 1
                and all(
                    v == "{searchTerms}"
                    for _, v in parse_qsl(parsed.query, keep_blank_values=True)
                )
            )
            if (
                parsed.username is not None
                or parsed.password is not None
                or parsed.query
                and not search_template
                or parsed.fragment
            ):
                raise ValueError(
                    "Configured source URLs cannot contain credentials or queries."
                )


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

    def configure(
        self,
        provider_id: str,
        plugin: str,
        options: Mapping[str, object],
        *,
        expected_revision: str | None | object = _UNSPECIFIED,
    ) -> SourceConfiguration:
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
        base = self.directory / provider_id
        self.directory.mkdir(parents=True, exist_ok=True)
        # Every configure caller shares this publication lock, including direct
        # API users. The immutable revision remains the recovery evidence when a
        # process dies between pointer publication and its administrative receipt.
        connection = sqlite3.connect(
            self.directory / ".configuration-lock.sqlite", timeout=30
        )
        try:
            connection.execute("BEGIN IMMEDIATE")
            try:
                current = self.get(provider_id).revision
            except FileNotFoundError:
                current = None
            if expected_revision is not _UNSPECIFIED and current not in (
                expected_revision,
                revision,
            ):
                raise ValueError("Provider configuration revision changed.")
            atomic_json(base / "configurations" / f"{revision}.json", document)
            atomic_json(base / "active.json", {"revision": revision})
            connection.commit()
        finally:
            connection.close()
        return self.get(provider_id, revision)

    def get(
        self, provider_id: str, revision: str | None = None, snapshot: str | None = None
    ) -> SourceConfiguration:
        token(provider_id, "provider_id")
        base = self.directory / provider_id
        if revision is None:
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

    def _options(self, config: SourceConfiguration) -> dict[str, object]:
        result = dict(config.options)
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
        self, provider_id: str, revision: str | None = None, snapshot: str | None = None
    ) -> Generator[ProviderAPI]:
        config = self.get(provider_id, revision, snapshot)
        if self.admission is not None:
            self.admission(config.plugin, provider_id)
        spec = load_provider_plugin(config.plugin)
        try:
            with spec.factory(provider_id, self._options(config)) as provider:
                ProviderRegistry((provider,))
                if provider.description.provider_id != provider_id:
                    raise ProviderUnavailable(
                        "Provider factory returned a different instance."
                    )
                if self.admission is None:
                    yield provider
                else:
                    from functools import partial

                    from LiuXin_alpha.providers.guarded import GuardedProvider

                    yield GuardedProvider(
                        provider, partial(self.admission, config.plugin, provider_id)
                    )
        except KeyError, OSError, ValueError:
            raise ProviderUnavailable(
                "Managed provider could not be opened; inspect its configuration."
            ) from None

    def refresh(
        self,
        provider_id: str,
        revision: str | None = None,
        *,
        operation_id: str | None = None,
        check: Callable[[], None] = lambda: None,
    ) -> dict[str, Any]:
        check()
        config = self.get(provider_id, revision)
        if self.admission is not None:
            self.admission(config.plugin, provider_id)
        spec = load_provider_plugin(config.plugin)
        if spec.refresh is None:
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
            content_revision = spec.refresh(
                provider_id, self._options(config), path, check
            )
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
            check()
            atomic_json(receipt_path, receipt)
            atomic_json(destination / "active.json", receipt)
        except BaseException:
            if not receipt_path.exists():
                path.unlink(missing_ok=True)
            raise
        return receipt
