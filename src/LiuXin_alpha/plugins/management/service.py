"""Compose plugin administration while leaving execution in domain registries."""

import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterable
from dataclasses import replace
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from LiuXin_alpha.providers.api import ProviderDescription, ProviderError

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
    ) -> None:
        from LiuXin_alpha.plugins.provider_sources import ProviderSources

        self.directory = Path(directory).resolve()
        self.policy = PluginPolicy(self.directory / "plugins" / "management.sqlite")
        self.sources = ProviderSources(
            source_directory or self.directory / "providers",
            admission=self.policy.require,
        )
        self.registered = registered
        self._providers: tuple[ProviderDescription, ...] = ()

    def observe_providers(self, descriptions: Iterable[ProviderDescription]) -> None:
        """Capture borrowed registry declarations; this does not claim live health."""
        self._providers = tuple(descriptions)

    def admit_provider(self, description: ProviderDescription) -> None:
        """Check the configured contribution, falling back to a borrowed provider kind."""
        self.policy.require(description.kind, description.provider_id)
        try:
            contribution = self.sources.get(description.provider_id).plugin
        except FileNotFoundError:
            contribution = description.kind
        self.policy.require(contribution, description.provider_id)

    def list(self) -> tuple[PluginDescription, ...]:
        """List passive evidence without loading plugins or probing dependencies."""
        entries = [
            *inventory.providers(),
            *inventory.application(),
            *inventory.diagnostics(),
            *self.registered(),
        ]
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
        for description in self._providers:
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
            if identity.startswith(("provider:", "source:")):
                family, _, name = identity.partition(":")
                entries.append(
                    PluginDescription(
                        identity,
                        unquote(name),
                        "provider",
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
            if entry.family == "provider":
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
        return inventory.merge_registered(result)

    def describe(self, identity: str) -> PluginDescription:
        """Resolve an exact management identity without triggering initialization."""
        for item in self.list():
            if item.id == identity:
                return item
        raise PluginManagementError("Unknown plugin identity.", "not_found")

    def _legacy_scope_matches(self) -> bool:
        from LiuXin_alpha.plugins.configuration import configuration_directory

        return self.directory == Path(configuration_directory()).resolve()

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
                schema=schema.descriptor(config.plugin if config else item.name),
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
            from LiuXin_alpha.providers.api.models import token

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
                "options": schema.validate(plugin, options),
            }
        item = self.describe(identity)
        if item.family != "application" or "configure" not in item.actions:
            raise PluginManagementError(
                "This plugin cannot be configured here.", "unsupported_operation"
            )
        if not isinstance(customization, str) or len(customization.encode()) > 32768:
            raise PluginManagementError("Customization must be a bounded string.")
        return {"valid": True, "customization": customization.strip()}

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
