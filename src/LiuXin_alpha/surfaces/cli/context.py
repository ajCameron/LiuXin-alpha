"""Compose command-local services and own every session until dispatch returns."""

from __future__ import annotations

import argparse
import hashlib
import logging
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from copy import deepcopy
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from LiuXin_alpha_plugins.cli import CONTEXT_API, CommandCoreClient
from LiuXin_alpha_plugins.preferences import PluginPreferencesClient, PreferenceScope

from LiuXin_alpha.databases.hidden_passwords import is_server_address

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.registry import PluginRegistration, RegistrySnapshot

    from LiuXin_alpha.configuration import ConfigurationPaths
    from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
    from LiuXin_alpha.core.settings import ResolvedSystemProfile


def _connection_arguments(
    args: argparse.Namespace,
    paths: ConfigurationPaths,
    profile: ResolvedSystemProfile | None,
) -> argparse.Namespace:
    """Freeze only host-owned options, without retaining the plugin's Namespace."""
    values = {
        name: deepcopy(getattr(args, name, None))
        for name in (
            "database",
            "core_endpoint",
            "core_token_file",
            "core_timeout",
            "job_ledger",
            "db_type",
            "system_root",
            "profile",
        )
    }
    values["db_type"] = values["db_type"] or "SQLite"
    values["core_timeout"] = (
        10.0 if values["core_timeout"] is None else values["core_timeout"]
    )
    direct = bool(values["database"] or values["core_endpoint"])
    if values["database"] and values["core_endpoint"]:
        raise ValueError("Use --database or --core-endpoint, not both.")
    if direct and (values["system_root"] or values["profile"]):
        raise ValueError(
            "Do not combine --database/--core-endpoint with --system-root/--profile."
        )
    if not direct and profile is not None:
        values.update(
            database=profile.values.get("database") or None,
            core_endpoint=profile.values.get("core_endpoint") or None,
            db_type=profile.values.get("db_type") or values["db_type"],
            database_metadata=deepcopy(profile.values.get("database_metadata") or {}),
        )
    if is_server_address(str(values["database"] or "")):
        values["db_type"] = "PostgreSQL"
    local_database = str(values["db_type"]).strip().casefold() not in {
        "postgres",
        "postgresql",
        "pg",
    }
    path_options = ["core_token_file", "job_ledger"]
    if local_database:
        path_options.append("database")
    for name in path_options:
        value = values.get(name)
        if value:
            values[name] = str(Path(value).expanduser().resolve())
    # The actual selectors have been consumed. Never reread an environment-selected
    # profile on a later open_core call, even if plugin code changes the environment.
    values.update(system_root=None, profile=None, configuration_paths=paths)
    return argparse.Namespace(**values)


class _Lifetime:
    def __init__(
        self,
        stack: ExitStack,
        service: PluginPreferencesService,
        connection: argparse.Namespace,
    ) -> None:
        self.stack = stack
        self.service = service
        self.connection = connection
        self.closed = False

    def require_open(self) -> None:
        if self.closed:
            raise ValueError("CLI command context is closed.")

    def query(self, name: str, payload: dict[str, Any] | None = None) -> Any:
        self.require_open()
        return self.service.query(name, payload)

    def command(
        self,
        name: str,
        payload: dict[str, Any] | None = None,
        *,
        command_id: str | None = None,
    ) -> Any:
        self.require_open()
        return self.service.command(name, payload, command_id=command_id)

    def open_core(
        self,
        *,
        enable_storage_manager: bool,
        enable_maintenance: bool,
    ) -> CommandCoreClient:
        from .common import open_cli_core

        self.require_open()
        if not (self.connection.database or self.connection.core_endpoint):
            raise ValueError(
                "Select a database, Core endpoint or deployment profile to open Core."
            )
        client = self.stack.enter_context(
            open_cli_core(
                deepcopy(self.connection),
                enable_storage_manager=enable_storage_manager,
                enable_maintenance=enable_maintenance,
                create=False,
            )
        )
        return _InvocationCore(self, client)


@dataclass(frozen=True)
class _InvocationCore:
    lifetime: _Lifetime = field(repr=False)
    client: CommandCoreClient = field(repr=False)

    def query(self, name: str, payload: dict[str, Any] | None = None) -> Any:
        self.lifetime.require_open()
        return self.client.query(name, payload)

    def command(
        self,
        name: str,
        payload: dict[str, Any] | None = None,
        *,
        command_id: str | None = None,
    ) -> Any:
        self.lifetime.require_open()
        return self.client.command(name, payload, command_id=command_id)


@dataclass(frozen=True)
class _CommandContext:
    contribution_id: str
    distribution: str
    distribution_version: str | None
    preferences: PluginPreferencesClient = field(repr=False)
    logger: logging.Logger = field(repr=False)
    data_dir: Path
    cache_dir: Path
    _lifetime: _Lifetime = field(repr=False)
    api_version: str = CONTEXT_API

    def open_core(
        self,
        *,
        enable_storage_manager: bool = False,
        enable_maintenance: bool = False,
    ) -> CommandCoreClient:
        return self._lifetime.open_core(
            enable_storage_manager=enable_storage_manager,
            enable_maintenance=enable_maintenance,
        )


@contextmanager
def command_context(
    row: PluginRegistration,
    snapshot: RegistrySnapshot,
    args: argparse.Namespace,
    paths: ConfigurationPaths,
    profile: ResolvedSystemProfile | None,
) -> Iterator[_CommandContext]:
    """Capture local settings before importing a handler; Core opens on demand."""
    import json

    from LiuXin_alpha_plugins.preferences.extensions import extension_declaration
    from LiuXin_alpha_plugins.registry import PluginRegistry

    from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
    from LiuXin_alpha.plugins.management.service import PluginManager
    from LiuXin_alpha.preferences import Preferences

    connection = _connection_arguments(args, paths, profile)
    identity = row.description.id
    declaration = extension_declaration(
        identity, json.loads(row.descriptor_json or "{}")
    )
    with ExitStack() as stack:
        manager = PluginManager(
            paths.components, registry=PluginRegistry((lambda: snapshot.registrations,))
        )
        stack.callback(manager.close)
        service = PluginPreferencesService(
            manager,
            Preferences(paths=paths, upgrade_on_load=False),
            (declaration,),
        )
        lifetime = _Lifetime(stack, service, connection)
        try:
            preferences = PluginPreferencesClient(lifetime, PreferenceScope(identity))
            directory = hashlib.sha256(identity.encode("utf-8")).hexdigest()
            parent = snapshot.registration(row.description.parent_id or "").description
            yield _CommandContext(
                identity,
                parent.name,
                row.description.version,
                preferences,
                logging.getLogger("LiuXin_alpha_plugins.cli." + identity),
                paths.components / "plugins" / "data" / directory,
                paths.components / "plugins" / "cache" / directory,
                lifetime,
            )
        finally:
            lifetime.closed = True
