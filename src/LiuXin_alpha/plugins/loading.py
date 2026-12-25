"""Load explicitly supplied providers without discovering a domain's plugins.

Composition owners supply bundled classes, installed paths and accepted families.
This module owns the common failure, stream-restoration and priority rules.
"""

from __future__ import annotations

import os
import sys
import time
import traceback
from collections.abc import Callable, Iterable, Mapping
from threading import RLock
from typing import TYPE_CHECKING

from LiuXin_alpha_plugins.api.application import PluginRuntimeAPI
from LiuXin_alpha_plugins.application import PluginBase as Plugin
from LiuXin_alpha_plugins.application import plugin_services

from LiuXin_alpha.plugins.base import _PluginRuntime
from LiuXin_alpha.plugins.lifecycle import callback_scope

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.preferences import CapturedPluginPreferences

_observations: dict[str, tuple[str, str | None]] = {}
_observation_lock = RLock()


def loading_observations() -> dict[str, tuple[str, str | None]]:
    """Copy completed initialization observations without importing any provider."""
    with _observation_lock:
        return dict(_observations)


def _observe(name: str, state: str, error: BaseException | None = None) -> None:
    from LiuXin_alpha_plugins.availability import observe

    from LiuXin_alpha.plugins.management.models import plugin_id

    with _observation_lock:
        _observations[name] = state, None if error is None else type(error).__name__
        while len(_observations) > 4096:
            del _observations[next(iter(_observations))]
    phase = (
        "shutdown"
        if state in ("retired", "shutdown_failed")
        else "discovery"
        if state == "load_failed"
        else "initialization"
    )
    observe(plugin_id("application", name), phase, state, error=error)


def retire_plugins(plugins: Iterable[Plugin]) -> None:
    """Attempt every owned cleanup in reverse order and report all failures."""
    failures: list[BaseException] = []
    unique = {id(plugin): plugin for plugin in plugins}
    for plugin in reversed(tuple(unique.values())):
        try:
            plugin.retire()
        except BaseException as error:
            _observe(plugin.name, "shutdown_failed", error)
            failures.append(error)
        else:
            _observe(plugin.name, "retired")
    if failures:
        raise BaseExceptionGroup("Plugin shutdown failed", failures)


def build_plugins(
    bundled: Iterable[type[Plugin]],
    installed: Mapping[str, str],
    plugin_dir: str,
    *,
    families: tuple[type[Plugin], ...] = (Plugin,),
    runtime: PluginRuntimeAPI | None = None,
    perf: bool = False,
    preferences: Callable[[type[Plugin]], CapturedPluginPreferences | None]
    | None = None,
) -> list[Plugin]:
    """Initialize providers in stable descending priority order.

    Installed providers precede bundled providers at equal priority. A bundled
    name shadows an installed entry without deleting its files or configuration.
    Ordinary provider failures are isolated; interrupts propagate to the host.
    """
    from LiuXin_alpha_plugins.availability import observe

    from LiuXin_alpha.plugins.configuration import name_is_disabled
    from LiuXin_alpha.plugins.zipplugin import loader

    providers = list(bundled)
    names = {provider.name for provider in providers}
    stdout, stderr = sys.stdout, sys.stderr
    candidates: list[tuple[type[Plugin], str | None]] = []
    plugins: list[Plugin] = []
    for name, stored_path in installed.items():
        if name in names or name_is_disabled(name):
            continue
        path = os.path.join(plugin_dir, name + ".zip")
        if not os.path.exists(path):
            path = stored_path
        try:
            provider = loader.load(path)
            if issubclass(provider, families):
                candidates.append((provider, path))
        except Exception as error:
            _observe(name, "load_failed", error)
            print(f"Failed to load plugin: {name}", file=stderr)
            traceback.print_exc(file=stderr)
        finally:
            sys.stdout, sys.stderr = stdout, stderr

    candidates.extend((provider, None) for provider in providers)
    try:
        for provider, path in candidates:
            observe(
                provider.__module__ + "." + provider.__qualname__,
                "discovery",
                "imported",
            )
            if name_is_disabled(provider.name):
                continue
            started = time.monotonic()
            plugin = None
            try:
                from LiuXin_alpha.plugins.preferences.host import (
                    initialization_preferences,
                )

                supplied = preferences(provider) if preferences is not None else None
                with (
                    initialization_preferences(supplied),
                    callback_scope(),
                    plugin_services(runtime or _PluginRuntime()),
                ):
                    plugin = provider(path)
                    plugin.initialize()
                plugins.append(plugin)
                _observe(provider.name, "initialized")
            except BaseException as error:
                if plugin is not None:
                    try:
                        retire_plugins((plugin,))
                    except BaseException as cleanup:
                        raise BaseExceptionGroup(
                            "Plugin initialization and cleanup failed", [error, cleanup]
                        ) from None
                if not isinstance(error, Exception):
                    raise
                _observe(provider.name, "initialization_failed", error)
                print(f"Failed to initialize plugin: {provider.name}", file=stderr)
                traceback.print_exc(file=stderr)
            finally:
                sys.stdout, sys.stderr = stdout, stderr
            if perf:
                print(
                    f"{provider.name:>50}: {time.monotonic() - started:.3f}",
                    file=stdout,
                )
        return sorted(plugins, key=lambda plugin: plugin.priority, reverse=True)
    except BaseException as error:
        try:
            retire_plugins(plugins)
        except BaseException as cleanup:
            raise BaseExceptionGroup(
                "Plugin startup and cleanup failed", [error, cleanup]
            ) from None
        raise
