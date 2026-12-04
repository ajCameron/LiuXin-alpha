"""Inspect installed metadata and passive domain declarations, never plugin code."""

import json
import sys
from collections import Counter
from collections.abc import Iterable
from dataclasses import replace
from importlib import metadata
from pathlib import Path
from urllib.parse import quote
from zipfile import BadZipFile, ZipFile

from .models import PluginDescription, PluginManagementError, plugin_id
from .schema import descriptor


def providers() -> list[PluginDescription]:
    """Enumerate distributions and contributions, preserving duplicate evidence."""
    entries = metadata.entry_points(group="liuxin.providers")
    counts = Counter(entry.name for entry in entries)
    result: dict[str, PluginDescription] = {}
    for entry in entries:
        distribution = entry.dist
        name = distribution.metadata["Name"] if distribution else "unknown"
        version = distribution.version if distribution else None
        parent = plugin_id("distribution", name or "unknown")
        result[parent] = PluginDescription(
            parent,
            name or "unknown",
            "package",
            kind="distribution",
            origin="installed",
            version=version,
        )
        identity = plugin_id("provider", entry.name)
        ambiguous = counts[entry.name] != 1
        capabilities: tuple[str, ...] = ()
        reason = "Duplicate installed entry-point name" if ambiguous else None
        if not ambiguous:
            try:
                spec = descriptor(entry.name)
                capabilities = tuple(spec.get("capabilities", ()))
                if spec.get("limited"):
                    reason = "No passive descriptor; metadata is limited"
            except PluginManagementError:
                reason = "Invalid passive descriptor"
        # One actionable identity, with ambiguity explicit instead of picking a winner.
        result[identity] = PluginDescription(
            identity,
            entry.name,
            "provider",
            parent_id=None if ambiguous else parent,
            origin="installed",
            version=None if ambiguous else version,
            available=False if ambiguous else None,
            scope="deployment",
            actions=("enable", "disable", "configuration.get"),
            reason=reason,
            capabilities=capabilities,
        )
    return list(result.values())


def application() -> list[PluginDescription]:
    """Read process-owned settings and bundled declarations without initializing."""
    from LiuXin_alpha.plugins.configuration import (
        config,
        default_disabled_plugins,
        refresh_configuration,
    )
    from LiuXin_alpha.utils.config.config_base import plugin_dir

    # This file is generated from declarations, not from successfully imported code.
    refresh_configuration()
    bundled = json.loads(Path(__file__).with_name("bundled.json").read_text())
    entries = {entry["name"]: entry for entry in bundled}
    for name, stored in config["plugins"].items():
        if name in entries:
            continue  # The execution host gives bundled names precedence too.
        path = Path(plugin_dir) / (name + ".zip")
        if not path.exists():
            path = Path(stored)
        description: dict[str, object] = {
            "name": name,
            "origin": str(path),
            "reason": "No passive manifest; metadata is limited",
            "can_disable": False,
        }
        try:
            with ZipFile(path) as archive:
                member = archive.getinfo("liuxin-plugin.json")
                if member.file_size > 65536:
                    raise ValueError("Oversized manifest")
                manifest = json.loads(archive.read(member))
                if manifest.get("name") != name or manifest.get("version") != 1:
                    raise ValueError("Invalid manifest")
                description.update(
                    can_disable=manifest.get("can_disable") is True,
                    version=manifest.get("plugin_version"),
                    reason=None,
                )
        except KeyError:
            pass
        except OSError, BadZipFile, ValueError, TypeError, AttributeError:
            description.update(reason="Missing or invalid plugin archive/manifest")
        entries[name] = description
    # Observe only instances already initialized by their owning hosts.
    observed: set[str] = set()
    for module_name in (
        "LiuXin_alpha.plugins.application",
        "LiuXin_alpha.file_formats.plugin_runtime",
    ):
        module = sys.modules.get(module_name)
        if module is not None:
            for plugin in getattr(module, "_initialized_plugins", ()) or ():
                if not getattr(plugin, "_retired", False):
                    observed.add(plugin.name)
    enabled = config["enabled_plugins"]
    disabled = config["disabled_plugins"] | default_disabled_plugins
    rows = [
        PluginDescription(
            plugin_id("application", name),
            name,
            "application",
            origin=str(entry.get("origin", "bundled")),
            version=str(entry["version"]) if entry.get("version") else None,
            enabled=name in enabled or name not in disabled,
            scope="process",
            runtime_state="initialized" if name in observed else "unknown",
            actions=("enable", "disable", "configure", "configuration.get")
            if entry.get("can_disable")
            else ("configuration.get",),
            reason=str(entry["reason"]) if entry.get("reason") else None,
        )
        for name, entry in entries.items()
    ]
    from LiuXin_alpha.plugins.availability import observations

    evidence = observations()
    result = []
    for row in rows:
        declaration = entries[row.name].get("declaration")
        relevant = tuple(
            item for item in evidence if item.identity in (row.id, declaration)
        )
        failures = [
            item
            for item in relevant
            if item.error_type is not None or item.state == "unavailable"
        ]
        row = replace(row, support_status="compatibility", observations=relevant)
        if row.name in observed:
            row = replace(row, available=True)
            cleanup = [item for item in failures if item.phase == "shutdown"]
            if cleanup:
                row = replace(
                    row, reason="A superseded plugin instance failed to shut down"
                )
        elif failures:
            failed = failures[-1]
            row = replace(
                row,
                available=False,
                runtime_state=failed.state,
                reason=failed.reason
                or "Latest plugin lifecycle operation failed ("
                + str(failed.error_type)
                + ")",
            )
        result.append(row)
    return result


def diagnostics() -> list[PluginDescription]:
    """Adapt passive registries; essential families remain diagnostic-only."""
    from LiuXin_alpha.databases.database_driver_plugins.registry import (
        get_registered_database_driver_names,
    )
    from LiuXin_alpha.plugins.availability import observations
    from LiuXin_alpha.storage.utils.backend_registry import DEFAULT_BACKEND_REGISTRY
    from LiuXin_alpha.utils.plugins import UNIVERSAL_PLUGINS
    from LiuXin_alpha.utils.plugins import plugins as utility_plugins

    result = [
        PluginDescription(plugin_id("database", name), name, "database")
        for name in get_registered_database_driver_names()
    ]
    result.extend(
        PluginDescription(
            plugin_id("storage", item.kind),
            item.label,
            "storage",
            capabilities=tuple(
                name.removeprefix("supports_")
                for name in (
                    "supports_folders",
                    "supports_hierarchical_list",
                    "supports_random_read",
                    "supports_random_write",
                    "supports_delete",
                    "supports_checksums",
                    "supports_immutable_objects",
                )
                if getattr(item, name)
            ),
        )
        for item in DEFAULT_BACKEND_REGISTRY
    )
    loaded = dict(utility_plugins._loaded)
    for name in UNIVERSAL_PLUGINS:
        observation = loaded.get(name)
        available = None if observation is None else observation.module is not None
        result.append(
            PluginDescription(
                plugin_id("utility", name),
                name,
                "utility",
                available=available,
                runtime_state="unknown"
                if available is None
                else "loaded"
                if available
                else "failed",
                reason="Utility resolver recorded a failure"
                if available is False
                else None,
            )
        )
    evidence = observations()
    for entry in json.loads(
        Path(__file__).with_name("legacy_families.json").read_text()
    ):
        identity = plugin_id("legacy", entry["name"])
        result.append(
            PluginDescription(
                identity,
                entry["label"],
                "legacy",
                installed=entry.get("installed", True),
                available=False
                if entry["status"] in ("unavailable", "retired")
                else None,
                support_status=entry["status"],
                reason=entry["reason"],
                observations=tuple(
                    item for item in evidence if item.identity == identity
                ),
            )
        )
    return result


def merge_registered(
    entries: Iterable[PluginDescription],
) -> tuple[PluginDescription, ...]:
    """Keep duplicate declarations visible, giving each diagnostic row an identity."""
    result: list[PluginDescription] = []
    seen: Counter[str] = Counter()
    for entry in entries:
        seen[entry.id] += 1
        if seen[entry.id] > 1:
            entry = replace(
                entry,
                id=entry.id + ":duplicate:" + quote(str(seen[entry.id])),
                actions=(),
                reason="Duplicate registered identity",
            )
        result.append(entry)
    return tuple(sorted(result, key=lambda item: item.id))


def maintenance(runtime: object, library_id: str) -> tuple[PluginDescription, ...]:
    """Observe an already attached maintenance runtime without querying its database."""
    declarations = getattr(runtime, "_declarations", {})
    installed = getattr(runtime, "_installed", {})
    return tuple(
        PluginDescription(
            plugin_id("maintenance", library_id + "/" + declaration.name),
            declaration.name,
            "maintenance",
            version=declaration.version,
            scope="library:" + library_id,
            runtime_state="registered",
            enabled=installed.get(declaration.name, {}).get("enabled"),
            capabilities=(str(declaration.mode),),
        )
        for declaration in declarations.values()
    )


def terminal(
    plugins: Iterable[object], session_id: str
) -> tuple[PluginDescription, ...]:
    """Describe explicitly supplied, already registered terminal lifecycle extensions."""
    return tuple(
        PluginDescription(
            plugin_id(
                "terminal",
                session_id + "/" + str(getattr(plugin, "name", type(plugin).__name__)),
            ),
            str(getattr(plugin, "name", type(plugin).__name__)),
            "terminal",
            scope="session:" + session_id,
            runtime_state="registered",
            capabilities=("startup", "shutdown"),
        )
        for plugin in plugins
    )
