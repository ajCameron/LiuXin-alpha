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
from importlib import metadata
from pathlib import Path
from types import MappingProxyType
from typing import TYPE_CHECKING, Protocol, runtime_checkable

if TYPE_CHECKING:
    from LiuXin_alpha.plugins.preferences import CapturedPluginPreferences
from LiuXin_alpha.providers.api import API_VERSION, ProviderAPI, ProviderUnavailable
from LiuXin_alpha.providers.api.models import token
from LiuXin_alpha.providers.registry import ProviderRegistry

ENTRY_POINT_GROUP = "liuxin.providers"
type ProviderFactory = Callable[
    [str, Mapping[str, object]], AbstractContextManager[ProviderAPI]
]


def _contribution(spec: ProviderPlugin) -> object:
    """Adapt an already loaded ZIP specification to the package loader shape."""
    return spec


@dataclass(frozen=True, slots=True)
class ProviderPlugin:
    """One versioned factory, exported identically by package and ZIP adapters.

    ``name`` matches the entry-point name. Construction must be passive; the
    factory's context owns opening and closing configured source instances.
    Options are adapter-defined, never copied into discovery descriptions.
    An optional ``refresh(provider_id, options, destination, check)`` builds an
    atomic local snapshot and returns its content revision. It calls ``check``
    between bounded units of work so a worker can cancel before activation.
    Preference-aware hosts use ``context_factory(id, options, preferences)`` and
    ``context_refresh(id, options, destination, check, preferences)`` when supplied.
    These receive an injected client before initialization; old factories retain
    their explicit options contract. Standalone contexts cannot persist settings.
    """

    name: str
    factory: ProviderFactory = field(repr=False)
    api_version: int = API_VERSION
    refresh: (
        Callable[[str, Mapping[str, object], Path, Callable[[], None]], str] | None
    ) = field(default=None, repr=False)

    context_factory: (
        Callable[
            [str, Mapping[str, object], CapturedPluginPreferences],
            AbstractContextManager[ProviderAPI],
        ]
        | None
    ) = field(default=None, repr=False)
    context_refresh: (
        Callable[
            [
                str,
                Mapping[str, object],
                Path,
                Callable[[], None],
                CapturedPluginPreferences,
            ],
            str,
        ]
        | None
    ) = field(default=None, repr=False)

    def __post_init__(self) -> None:
        token(self.name, "plugin name")
        for hook in (self.context_factory, self.context_refresh):
            if hook is not None and not callable(hook):
                raise ValueError("Preference-aware provider hooks must be callable.")
        if type(self.api_version) is not int or self.api_version != API_VERSION:
            raise ValueError("Unsupported Provider plugin API version.")
        if not callable(self.factory):
            raise ValueError("Provider plugin factory must be callable.")
        if self.refresh is not None and not callable(self.refresh):
            raise ValueError("Provider refresh hook must be callable.")


def load_provider_plugin(name: str) -> ProviderPlugin:
    """Explicitly load one installed package for a managed worker operation."""
    token(name, "plugin name")
    entries = tuple(
        ep for ep in metadata.entry_points(group=ENTRY_POINT_GROUP) if ep.name == name
    )
    if len(entries) != 1:
        raise ProviderUnavailable(
            "Managed provider requires exactly one installed package."
        )
    result = entries[0].load()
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


def installed_provider_plugins() -> tuple[InstalledProviderPlugin, ...]:
    """List installed package contributions, including ambiguous duplicate names."""
    return tuple(
        sorted(
            (
                InstalledProviderPlugin(
                    ep.name,
                    ep.dist.metadata["Name"] or "" if ep.dist else "",
                    ep.dist.version if ep.dist else "",
                )
                for ep in metadata.entry_points(group=ENTRY_POINT_GROUP)
            ),
            key=lambda item: (item.name, item.distribution, item.version),
        )
    )


@contextmanager
def open_provider_plugins(
    configurations: Iterable[ProviderConfiguration],
    *,
    zip_plugins: Iterable[ProviderZipPlugin] = (),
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
        for ep in metadata.entry_points(group=ENTRY_POINT_GROUP):
            if ep.name in selected:
                candidates[ep.name].append(ep.load)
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
                    from LiuXin_alpha.providers.guarded import GuardedProvider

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
    from LiuXin_alpha.plugins.management.models import plugin_id
    from LiuXin_alpha.plugins.preferences import CapturedPluginPreferences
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
