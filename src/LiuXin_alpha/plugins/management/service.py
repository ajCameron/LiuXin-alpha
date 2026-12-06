"""Compose plugin administration while leaving execution in domain registries."""

import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterable
from contextvars import ContextVar
from dataclasses import replace
from functools import wraps
from pathlib import Path
from threading import RLock
from typing import Any
from urllib.parse import unquote

from liuxin_alpha_plugins.providers.api import ProviderDescription, ProviderError
from liuxin_alpha_plugins.registry import (
    PluginRegistration,
    PluginRegistry,
    PluginRegistryError,
    RegistryAttachment,
    RegistrySnapshot,
)

from . import inventory, schema
from .models import PluginDescription, PluginManagementError, plugin_id
from .policy import PluginPolicy


def _digest(value: object) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


def _replay(receipt: dict[str, Any]) -> dict[str, Any]:
    """Replay a retained decision without retrying rejected or completed effects."""
    if receipt["state"] == "failed":
        raise PluginManagementError(
            receipt["error"]["message"], receipt["error"]["code"]
        )
    return {**receipt, "replayed": True}


def _inspection(method):
    """Reuse one lazily captured snapshot throughout a management operation."""

    @wraps(method)
    def call(self, *args, **kwargs):
        self._require_open()
        if self._inspection_scope.get() is not None:
            return method(self, *args, **kwargs)
        token = self._inspection_scope.set([])
        try:
            return method(self, *args, **kwargs)
        except PluginRegistryError as exc:
            raise PluginManagementError(str(exc), exc.code) from exc
        finally:
            self._inspection_scope.reset(token)

    return call


class PluginManager:
    """An explicitly scoped service, safe to construct before resources open.

    Provider policy and sources belong to this deployment. Legacy application
    settings retain their process owner; writes are refused when that owner is a
    different configuration directory. Domain hosts may supply passive snapshots
    for registered maintenance and terminal extensions through ``registered``.
    """

    def __init__(
        self,
        directory: str | Path,
        *,
        source_directory: str | Path | None = None,
        registered: Callable[[], Iterable[PluginDescription]] = lambda: (),
        registry: PluginRegistry | None = None,
    ) -> None:
        from LiuXin_alpha.plugins.provider_sources import ProviderSources

        self.directory = Path(directory).resolve()
        from LiuXin_alpha.plugins.packages.runtime import bootstrap

        bootstrap(self.directory)
        self._closed = False
        self.policy = PluginPolicy(self.directory / "plugins" / "management.sqlite")
        self.sources = ProviderSources(
            source_directory or self.directory / "providers",
            admission=self.policy.require,
        )
        self.registered = registered
        self._providers: tuple[ProviderDescription, ...] = ()
        self._borrowed: dict[object, tuple[ProviderDescription, ...]] = {}
        self._borrowed_lock = RLock()
        self._inspection_scope: ContextVar[list[RegistrySnapshot] | None] = ContextVar(
            "plugin_management_inspection", default=None
        )
        if registry is None:
            from liuxin_alpha_plugins.registry.packages import discover_packages

            registry = PluginRegistry(
                (
                    discover_packages,
                    lambda: (
                        PluginRegistration(row) for row in inventory.application()
                    ),
                    lambda: (
                        PluginRegistration(row) for row in inventory.diagnostics()
                    ),
                )
            )
        self.registry = registry
        self._projection_attachment = registry.attach_projection(
            self._project, key="management"
        )
        self._registered_attachment = registry.attach(
            lambda: (PluginRegistration(row) for row in self.registered())
        )

    @property
    def packages(self):
        """Open the package service lazily; inspection does not require pip."""
        self._require_open()
        from LiuXin_alpha.plugins.packages.service import PackageService

        return PackageService(self.directory)

    def close(self) -> None:
        """Detach this manager's declarations without closing borrowed domain hosts."""
        self._closed = True
        self._registered_attachment.close()
        self._projection_attachment.close()

    def _require_open(self) -> None:
        if self._closed:
            raise PluginManagementError(
                "Plugin manager is closed.", "plugin_unavailable"
            )

    def _capture(self) -> RegistrySnapshot:
        scope = self._inspection_scope.get()
        if scope:
            return scope[0]
        snapshot = self.registry.refresh()
        if scope is not None:
            scope.append(snapshot)
        return snapshot

    @_inspection
    def registration(self, identity: str) -> PluginRegistration:
        """Inspect one unambiguous passive declaration without loading its code."""
        return self._capture().registration(identity)

    def attach_descriptions(
        self, source: Callable[[], Iterable[PluginDescription]]
    ) -> RegistryAttachment:
        """Attach a passive host view; the returned handle owns declarations only."""
        self._require_open()
        return self.registry.attach(
            lambda: (PluginRegistration(row) for row in source())
        )

    def attach_format_registry(
        self, registry: object, *, scope: str
    ) -> RegistryAttachment:
        """Observe an explicitly supplied native format registry without constructing providers."""
        return self.attach_descriptions(lambda: inventory.formats(registry, scope))

    def observe_providers(self, descriptions: Iterable[ProviderDescription]) -> None:
        """Capture borrowed registry declarations; this does not claim live health."""
        self._require_open()
        self._providers = tuple(descriptions)

    def attach_providers(
        self, descriptions: Iterable[ProviderDescription]
    ) -> RegistryAttachment:
        """Capture a host's borrowed source descriptions until explicit detachment."""
        self._require_open()
        captured = tuple(descriptions)
        token = object()
        with self._borrowed_lock:
            self._borrowed[token] = captured
            attachment = self.registry.attach(lambda: ())

        def detach() -> None:
            with self._borrowed_lock:
                self._borrowed.pop(token, None)
                attachment.close()

        return RegistryAttachment(detach)

    def admit_provider(self, description: ProviderDescription) -> None:
        """Check the configured contribution, falling back to a borrowed provider kind."""
        self._require_open()
        self.policy.require(description.kind, description.provider_id)
        try:
            contribution = self.sources.get(description.provider_id).plugin
        except FileNotFoundError:
            contribution = description.kind
        self.policy.require(contribution, description.provider_id)

    def _project(self, snapshot: RegistrySnapshot) -> Iterable[PluginRegistration]:
        """Combine declarations with configured instances and current policy."""
        entries = [item.description for item in snapshot.registrations]
        known = {item.id for item in entries}
        if self.sources.directory.exists():
            for path in sorted(self.sources.directory.iterdir()):
                if not path.is_dir() or not (
                    (path / "active.json").exists()
                    or (path / "profiles.json").exists()
                    or (path / "profiles-adopted.json").exists()
                ):
                    continue
                identity = plugin_id("source", path.name)
                try:
                    config = self.sources.get(path.name)
                    parent = plugin_id("provider", config.plugin)
                    missing = parent not in known
                    if missing:
                        entries.append(
                            PluginDescription(
                                parent,
                                config.plugin,
                                "provider",
                                installed=False,
                                available=False,
                                scope="deployment",
                                actions=("enable", "disable"),
                                reason="Configured provider package is not installed",
                            )
                        )
                        known.add(parent)
                    parent_description = next(
                        item for item in entries if item.id == parent
                    )
                    entries.append(
                        PluginDescription(
                            identity,
                            path.name,
                            "provider",
                            kind="instance",
                            parent_id=parent,
                            origin="configured",
                            scope="deployment",
                            available=False
                            if parent_description.available is False
                            else None,
                            actions=(
                                "enable",
                                "disable",
                                "configure",
                                "configuration.get",
                            ),
                            reason=parent_description.reason
                            if parent_description.available is False
                            else None,
                        )
                    )
                except OSError, ValueError, KeyError, TypeError, ProviderError:
                    entries.append(
                        PluginDescription(
                            identity,
                            path.name,
                            "provider",
                            kind="instance",
                            origin="configured",
                            available=False,
                            scope="deployment",
                            reason="Invalid managed source configuration",
                        )
                    )
        known = {item.id for item in entries}
        with self._borrowed_lock:
            borrowed = self._providers + tuple(
                d for group in self._borrowed.values() for d in group
            )
        for description in borrowed:
            parent = plugin_id("provider", description.kind)
            identity = plugin_id("source", description.provider_id)
            if identity in known:
                entries = [
                    replace(item, runtime_state="registered")
                    if item.id == identity
                    else item
                    for item in entries
                ]
                continue
            if parent not in known:
                entries.append(
                    PluginDescription(
                        parent,
                        description.kind,
                        "provider",
                        origin="borrowed",
                        scope="deployment",
                        runtime_state="registered",
                        actions=("enable", "disable"),
                    )
                )
                known.add(parent)
            entries.append(
                PluginDescription(
                    identity,
                    description.provider_id,
                    "provider",
                    kind="instance",
                    parent_id=parent,
                    origin="borrowed",
                    scope="deployment",
                    runtime_state="registered",
                    actions=("enable", "disable"),
                )
            )
            known.add(identity)
        states = self.policy.states()
        known = {item.id for item in entries}
        for identity in states.keys() - known:
            if identity.startswith(("provider:", "source:", "extension:")):
                family, _, name = identity.partition(":")
                entries.append(
                    PluginDescription(
                        identity,
                        unquote(name),
                        "extension" if family == "extension" else "provider",
                        kind="instance" if family == "source" else "contribution",
                        installed=False,
                        available=False,
                        origin="retained-policy",
                        scope="deployment",
                        actions=("enable", "disable"),
                        reason="Policy retained for a missing contribution or source",
                    )
                )
        result = []
        for entry in entries:
            if entry.family in ("provider", "extension"):
                enabled = states.get(entry.id, (True, 0))[0]
                if entry.kind == "instance" and entry.parent_id:
                    enabled = enabled and states.get(entry.parent_id, (True, 0))[0]
                entry = replace(entry, enabled=enabled)
            if entry.family == "application" and not self._legacy_scope_matches():
                entry = replace(
                    entry,
                    actions=("configuration.get",),
                    reason=((entry.reason + "; ") if entry.reason else "")
                    + "Legacy plugin settings belong to another process configuration scope",
                )
            result.append(entry)
        originals: dict[str, list[PluginRegistration]] = {}
        for item in snapshot.registrations:
            originals.setdefault(item.description.id, []).append(item)
        for row in result:
            matches = originals.get(row.id, [])
            yield (
                replace(matches.pop(0), description=row)
                if matches
                else PluginRegistration(row)
            )

    @_inspection
    def list(
        self,
        *,
        family: str | None = None,
        capability: str | None = None,
        scope: str | None = None,
    ) -> tuple[PluginDescription, ...]:
        """Refresh once and filter the complete passive management snapshot."""
        return self._capture().list(family=family, capability=capability, scope=scope)

    @_inspection
    def describe(self, identity: str) -> PluginDescription:
        """Resolve an exact management identity without triggering initialization."""
        for item in self.list():
            if item.id == identity:
                return item
        raise PluginManagementError("Unknown plugin identity.", "not_found")

    def _legacy_scope_matches(self) -> bool:
        from LiuXin_alpha.plugins.configuration import configuration_directory

        return self.directory == Path(configuration_directory()).resolve()

    @_inspection
    def configuration(self, identity: str) -> dict[str, Any]:
        """Return schema, redacted values, revision and effective timing."""
        item = self.describe(identity)
        result: dict[str, Any] = {
            "id": identity,
            "scope": item.scope,
            "policy_revision": self.policy.states().get(identity, (True, 0))[1],
            "effective": "next_open; queued jobs retain their captured configuration",
        }
        if item.family == "provider":
            config = self.sources.get(item.name) if item.kind == "instance" else None
            result.update(
                schema=schema.descriptor(
                    config.plugin if config else item.name, snapshot=self._capture()
                ),
                revision=config.revision if config else None,
                options=dict(config.options) if config else {},
            )
        elif item.family == "application":
            from LiuXin_alpha.plugins.configuration import config as legacy_config

            value = legacy_config["plugin_customization"].get(item.name, "")
            result.update(
                revision=_digest(value),
                customization="<redacted>" if value else "",
                schema={"type": "string"},
                effective="next dispatch or reopen, according to the plugin",
            )
        else:
            raise PluginManagementError(
                "This family is diagnostic-only.", "unsupported_operation"
            )
        return result

    @_inspection
    def validate(
        self,
        identity: str,
        *,
        plugin: str | None = None,
        options: object = None,
        customization: str | None = None,
    ) -> dict[str, Any]:
        """Validate configuration without changing pointers or opening source data."""
        if identity.startswith("source:"):
            from liuxin_alpha_plugins.providers.api.models import token

            name = unquote(identity.removeprefix("source:"))
            token(name, "provider_id")
            if identity != plugin_id("source", name):
                raise PluginManagementError("Noncanonical source identity.")
            if plugin is None:
                plugin = self.sources.get(name).plugin
            token(plugin, "plugin")
            return {
                "valid": True,
                "plugin": plugin,
                "options": schema.validate(plugin, options, snapshot=self._capture()),
            }
        item = self.describe(identity)
        if item.family != "application" or "configure" not in item.actions:
            raise PluginManagementError(
                "This plugin cannot be configured here.", "unsupported_operation"
            )
        if not isinstance(customization, str) or len(customization.encode()) > 32768:
            raise PluginManagementError("Customization must be a bounded string.")
        return {"valid": True, "customization": customization.strip()}

    @_inspection
    def change(
        self, operation: str, payload: dict[str, Any], command_id: str
    ) -> dict[str, Any]:
        """Apply desired state once, with CAS and an interruption-safe intent receipt.

        A prepared configuration blocks competing manager edits of the same target.
        Replaying the same UUID may finish its pointer publication. Completed UUIDs
        return their historical receipt and never undo newer edits. Policy writes
        and receipts commit together. Filesystem publication has a retained intent.
        """
        if (
            not isinstance(command_id, str)
            or not command_id.strip()
            or len(command_id) > 200
            or "\x00" in command_id
        ):
            raise PluginManagementError("Invalid command_id.")
        if operation not in ("enable", "disable", "configure"):
            raise PluginManagementError("Unknown plugin operation.")
        identity = payload.get("id")
        if not isinstance(identity, str):
            raise PluginManagementError("id must be a plugin identity.")
        fingerprint = _digest([operation, payload])
        with self.policy.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row is not None:
                if row["fingerprint"] != fingerprint:
                    raise PluginManagementError(
                        "Command ID already names different input.", "command_conflict"
                    )
                if row["receipt"] is not None:
                    return _replay(json.loads(row["receipt"]))
                intent = json.loads(row["intent"])
            else:
                if connection.execute(
                    "SELECT 1 FROM commands WHERE target=? AND receipt IS NULL",
                    (identity,),
                ).fetchone():
                    raise PluginManagementError(
                        "Resume the pending command for this plugin first.",
                        "command_pending",
                    )
                intent = self._prepare(operation, identity, payload)
                connection.execute(
                    "INSERT INTO commands VALUES (?,?,?,?,NULL)",
                    (command_id, identity, fingerprint, json.dumps(intent)),
                )
        with self.policy.transaction() as connection:
            row = connection.execute(
                "SELECT receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row[0] is not None:
                return _replay(json.loads(row[0]))
            try:
                receipt = {**self._apply(connection, intent), "state": "succeeded"}
            except PluginManagementError as error:
                # A definitive conflict closes the intent so an administrator can
                # submit fresh reviewed input. I/O failures remain recoverable.
                receipt = {
                    "state": "failed",
                    "error": {"code": error.code, "message": str(error)},
                }
            receipt.update(
                command_id=command_id,
                id=identity,
                operation=operation,
                replayed=False,
            )
            connection.execute(
                "UPDATE commands SET receipt=? WHERE id=?",
                (json.dumps(receipt), command_id),
            )
        if receipt["state"] == "failed":
            return _replay(receipt)
        return receipt

    def _prepare(
        self, operation: str, identity: str, payload: dict[str, Any]
    ) -> dict[str, Any]:
        if operation == "configure":
            checked = self.validate(
                identity,
                plugin=payload.get("plugin"),
                options=payload.get("options"),
                customization=payload.get("customization"),
            )
            if "expected_revision" not in payload:
                raise PluginManagementError(
                    "expected_revision is required; use null to create a source."
                )
            if identity.startswith("source:"):
                try:
                    current = self.sources.get(unquote(identity[7:])).revision
                except FileNotFoundError:
                    current = None
            else:
                current = self.configuration(identity)["revision"]
            if current != payload["expected_revision"]:
                raise PluginManagementError(
                    "Configuration revision changed.", "configuration_conflict"
                )
            return {
                "operation": operation,
                "id": identity,
                "previous": current,
                **checked,
            }
        item = self.describe(identity)
        if operation not in item.actions:
            raise PluginManagementError(
                "This plugin is diagnostic-only or cannot be disabled.",
                "unsupported_operation",
            )
        policy_revision = self.policy.states().get(identity, (True, 0))[1]
        if (
            "expected_revision" in payload
            and payload["expected_revision"] != policy_revision
        ):
            raise PluginManagementError(
                "Policy revision changed.", "configuration_conflict"
            )
        return {
            "operation": operation,
            "id": identity,
            "name": item.name,
            "family": item.family,
        }

    def _apply(
        self, connection: sqlite3.Connection, intent: dict[str, Any]
    ) -> dict[str, Any]:
        identity = intent["id"]
        if intent["operation"] == "configure":
            if identity.startswith("source:"):
                name = unquote(identity[7:])
                desired = {
                    "version": 1,
                    "provider_id": name,
                    "plugin": intent["plugin"],
                    "options": intent["options"],
                }
                revision = _digest(desired)
                try:
                    current = self.sources.get(name).revision
                except FileNotFoundError:
                    current = None
                if current not in (intent["previous"], revision):
                    raise PluginManagementError(
                        "Source changed while command was interrupted.",
                        "configuration_conflict",
                    )
                if current != revision:
                    try:
                        self.sources.configure(
                            name,
                            intent["plugin"],
                            intent["options"],
                            expected_revision=intent["previous"],
                        )
                    except ValueError:
                        raise PluginManagementError(
                            "Source changed while command was interrupted.",
                            "configuration_conflict",
                        ) from None
                return {
                    "revision": revision,
                    "effective": "next_open",
                    "queued_jobs": "retain_captured_revision",
                }
            from LiuXin_alpha.plugins.configuration import config, refresh_configuration

            if not self._legacy_scope_matches():
                raise PluginManagementError(
                    "Legacy plugin configuration scope changed.",
                    "configuration_conflict",
                )
            name = unquote(identity.removeprefix("application:"))
            refresh_configuration()
            values = dict(config["plugin_customization"])
            revision = _digest(intent["customization"])
            if _digest(values.get(name, "")) not in (intent["previous"], revision):
                raise PluginManagementError(
                    "Customization changed while command was interrupted.",
                    "configuration_conflict",
                )
            values[name] = intent["customization"]
            config["plugin_customization"] = values
            return {"revision": revision, "effective": "next_dispatch_or_reopen"}
        enabled = intent["operation"] == "enable"
        if intent["family"] == "application":
            from LiuXin_alpha.plugins.configuration import config, refresh_configuration

            if not self._legacy_scope_matches():
                raise PluginManagementError(
                    "Legacy plugin configuration scope changed.",
                    "configuration_conflict",
                )
            refresh_configuration()
            enabled_names = set(config["enabled_plugins"])
            disabled = set(config["disabled_plugins"])
            (enabled_names.add if enabled else enabled_names.discard)(intent["name"])
            (disabled.discard if enabled else disabled.add)(intent["name"])
            config["enabled_plugins"] = enabled_names
            config["disabled_plugins"] = disabled
        connection.execute(
            "INSERT INTO policy VALUES (?,?,1) ON CONFLICT(id) DO UPDATE SET enabled=excluded.enabled, revision=policy.revision+1",
            (identity, int(enabled)),
        )
        revision = connection.execute(
            "SELECT revision FROM policy WHERE id=?", (identity,)
        ).fetchone()[0]
        return {
            "enabled": enabled,
            "policy_revision": revision,
            "effective": "new_operations",
            "running_operations": "allowed_to_finish",
            "reopen_required": intent["family"] == "application" and enabled,
        }
