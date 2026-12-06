"""Compose explicitly selected external Providers from wheels or ZIP plugins.

Package discovery reads entry-point metadata without importing plugin code.
Only selected factories load. Installing a wheel does not enable it. ZIP callers
pass already initialized, enabled application plugins; their lifecycle remains
owned by the ZIP application host. Provider instances have a separate context
lifetime, enclosing Core's lifetime. Neither route is a sandbox for plugin code.
"""

from __future__ import annotations

from collections.abc import Callable, Generator, Iterable, Mapping
from contextlib import AbstractContextManager, ExitStack, contextmanager
from dataclasses import dataclass, field
from functools import partial
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from liuxin_alpha_plugins.preferences import CapturedPluginPreferences
from liuxin_alpha_plugins.providers.api import API_VERSION as API_VERSION
from liuxin_alpha_plugins.providers.api import ProviderAPI, ProviderUnavailable
from liuxin_alpha_plugins.providers.api.models import token
from liuxin_alpha_plugins.providers.plugin import (
    ProviderFactory as ProviderFactory,
)
from liuxin_alpha_plugins.providers.plugin import (
    ProviderPlugin as ProviderPlugin,
)
from liuxin_alpha_plugins.providers.registry import ProviderRegistry
from liuxin_alpha_plugins.registry import RegistrySnapshot, plugin_id

ENTRY_POINT_GROUP = "liuxin.providers"


def _contribution(spec: ProviderPlugin) -> object:
    """Adapt an already loaded ZIP specification to the package loader shape."""
    return spec


def load_provider_plugin(
    name: str, *, snapshot: RegistrySnapshot | None = None
) -> ProviderPlugin:
    """Explicitly load one installed package for a managed worker operation."""
    token(name, "plugin name")
    from liuxin_alpha_plugins.registry.packages import provider_snapshot

    try:
        captured = snapshot if snapshot is not None else provider_snapshot()
        result = captured.resolve(plugin_id("provider", name)).load()
    except ValueError as exc:
        raise ProviderUnavailable(
            "Managed provider requires exactly one available installed package."
        ) from exc
    if not isinstance(result, ProviderPlugin) or result.name != name:
        raise ProviderUnavailable("Installed provider specification is invalid.")
    return result


@dataclass(frozen=True, slots=True)
class ProviderConfiguration:
    """Select a factory and stable instance ID; options belong to that adapter.

    Disabled entries neither import code nor create instances. The host copies
    the top-level options mapping and never logs its values. Callers retain
    responsibility for nested values and credential storage.
    """

    plugin: str
    provider_id: str
    options: Mapping[str, object] = field(default_factory=dict, repr=False)
    enabled: bool = True

    def __post_init__(self) -> None:
        token(self.plugin, "plugin name")
        token(self.provider_id, "provider_id")
        if type(self.enabled) is not bool:
            raise ValueError("enabled must be a boolean.")
        object.__setattr__(self, "options", MappingProxyType(dict(self.options)))


@runtime_checkable
class ProviderZipPlugin(Protocol):
    """Optional contribution hook on an initialized application ZIP plugin."""

    def provider_plugins(self) -> Iterable[ProviderPlugin]:
        """Return passive factory specifications; do not open source connections."""
        ...


def enabled_zip_provider_plugins() -> tuple[ProviderZipPlugin, ...]:
    """Explicitly initialize the existing ZIP host and select enabled contributors.

    This opt-in bridge may import application plugins. Package-only hosts need not
    call it; package discovery and Core imports never initialize the ZIP system.
    """
    from .application import initialized_plugins, is_disabled

    return tuple(
        plugin
        for plugin in initialized_plugins()
        if isinstance(plugin, ProviderZipPlugin) and not is_disabled(plugin)
    )


@dataclass(frozen=True, slots=True)
class InstalledProviderPlugin:
    """Package metadata only; inspecting it does not import the entry point."""

    name: str
    distribution: str
    version: str


def installed_provider_plugins(
    *, snapshot: RegistrySnapshot | None = None
) -> tuple[InstalledProviderPlugin, ...]:
    """List captured package metadata, including ambiguous duplicate names."""
    from liuxin_alpha_plugins.registry.packages import provider_snapshot

    captured = snapshot if snapshot is not None else provider_snapshot()
    names = {
        r.description.id: r.description.name
        for r in captured.registrations
        if r.description.kind == "distribution"
    }
    return tuple(
        sorted(
            (
                InstalledProviderPlugin(
                    r.description.name,
                    names.get(r.description.parent_id or "", ""),
                    r.description.version or "",
                )
                for r in captured.registrations
                if r.description.family == "provider"
                and r.description.origin == "installed"
            ),
            key=lambda item: (item.name, item.distribution, item.version),
        )
    )


@contextmanager
def open_provider_plugins(
    configurations: Iterable[ProviderConfiguration],
    *,
    zip_plugins: Iterable[ProviderZipPlugin] = (),
    snapshot: RegistrySnapshot | None = None,
    admission: Callable[[str, str], None] | None = None,
    preferences: Callable[[ProviderConfiguration], CapturedPluginPreferences]
    | None = None,
) -> Generator[tuple[ProviderAPI, ...]]:
    """Open selected factories with rollback and reverse-order cleanup.

    Conflicting names fail explicitly; neither installation route silently wins.
    Disabled/unselected entry points are never imported. Keep this context open
    until Core shuts down, including construction failures. No global registration,
    package installation or persisted configuration changes occur here.
    """
    configs = tuple(c for c in configurations if c.enabled)
    if admission is not None:
        for config in configs:
            admission(config.plugin, config.provider_id)
    if len({c.provider_id for c in configs}) != len(configs):
        raise ValueError("Duplicate configured provider ID.")
    selected = {c.plugin for c in configs}
    candidates: dict[str, list[Callable[[], object]]] = {name: [] for name in selected}
    if selected:
        from liuxin_alpha_plugins.registry.packages import provider_snapshot

        captured = snapshot if snapshot is not None else provider_snapshot()
        for name in selected:
            matches = [
                r
                for r in captured.registrations
                if r.description.id == plugin_id("provider", name)
                and r.description.origin == "installed"
            ]
            if matches:
                if len(matches) != 1:
                    raise ValueError(
                        f"Provider plugin {name!r} must have exactly one installed contribution."
                    )
                candidates[name].append(
                    captured.resolve(plugin_id("provider", name)).load
                )
        for plugin in zip_plugins:
            for zip_spec in plugin.provider_plugins():
                if not isinstance(zip_spec, ProviderPlugin):
                    raise ValueError(
                        "ZIP provider hook returned an invalid specification."
                    )
                if zip_spec.name in selected:
                    candidates[zip_spec.name].append(partial(_contribution, zip_spec))
    for name, loaders in candidates.items():
        if len(loaders) != 1:
            raise ValueError(
                f"Provider plugin {name!r} must have exactly one installed contribution."
            )
    with ExitStack() as stack:
        providers: list[ProviderAPI] = []
        loaded: dict[str, ProviderPlugin] = {}
        for config in configs:
            try:
                spec = loaded.get(config.plugin)
                if spec is None:
                    result = candidates[config.plugin][0]()
                    if (
                        not isinstance(result, ProviderPlugin)
                        or result.name != config.plugin
                    ):
                        raise ValueError(
                            "Entry point returned an invalid Provider plugin specification."
                        )
                    spec = loaded[config.plugin] = result
                provider = stack.enter_context(
                    open_provider_factory(
                        spec,
                        config.provider_id,
                        config.options,
                        preferences(config) if preferences is not None else None,
                    )
                )
                ProviderRegistry((provider,))
                if provider.description.provider_id != config.provider_id:
                    raise ValueError(
                        "Factory returned a different configured provider ID."
                    )
                if admission is not None:
                    from liuxin_alpha_plugins.providers.guarded import GuardedProvider

                    provider = GuardedProvider(
                        provider, partial(admission, config.plugin, config.provider_id)
                    )
                providers.append(provider)
            except Exception as exc:
                raise ProviderUnavailable(
                    "Configured Provider plugin could not be opened."
                ) from exc
        yield tuple(providers)


def standalone_preferences(
    plugin: str,
    instance: str,
    options: Mapping[str, object],
    *,
    revision: str | None = None,
) -> CapturedPluginPreferences:
    """Adapt explicit standalone options without creating an application or claiming persistence."""
    from liuxin_alpha_plugins.preferences import CapturedPluginPreferences

    from LiuXin_alpha.plugins.management.models import plugin_id
    from LiuXin_alpha.plugins.preferences.store import digest

    return CapturedPluginPreferences(
        {
            "target": {
                "contribution": plugin_id("provider", plugin),
                "instance": instance,
                "profile": "default",
            },
            "revision": revision,
            "selection_revision": None,
            "schema_revision": None,
            "application_revision": digest({}),
            "values": dict(options),
            "application": {},
            "durable_writes": False,
            "effective": "captured_operation",
        }
    )


def open_provider_factory(
    spec: ProviderPlugin,
    instance: str,
    options: Mapping[str, object],
    preferences: CapturedPluginPreferences | None = None,
) -> AbstractContextManager[ProviderAPI]:
    """Supply the explicit context hook before plugin initialization; retain old factories."""
    if spec.context_factory is None:
        return spec.factory(instance, options)
    captured = (
        preferences
        if preferences is not None
        else standalone_preferences(spec.name, instance, options)
    )
    return spec.context_factory(instance, options, captured)
