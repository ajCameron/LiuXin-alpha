"""Capture a generation once per process without importing its implementations."""

import importlib
import sys
from threading import RLock

from LiuXin_alpha.plugins.management.models import PluginManagementError

from .store import Store, digest

_lock = RLock()
_captured = {}
_owner = None


def captured(components):
    store = Store(components)
    with _lock:
        return _captured.get(str(store.root))


def bootstrap(components):
    """Keep live processes on their original generation, including no generation."""
    global _owner
    store = Store(components)
    key = str(store.root)
    with _lock:
        if _owner is not None and _owner != key:
            raise PluginManagementError(
                "Managed packages belong to another component scope; use a separate process.",
                "plugin_restart_required",
            )
        if key in _captured:
            return _captured[key]
        identity = store.state()["selected"]
        if identity is not None:
            if any(scope != key for scope in _captured):
                raise PluginManagementError(
                    "Managed packages from another component scope are already loaded; use a separate process.",
                    "plugin_restart_required",
                )
            from .tooling import environment

            generation = store.generation(identity)
            if generation["base"] != digest(environment()):
                raise PluginManagementError(
                    "The base Python environment changed; replan packages before starting this scope.",
                    "plugin_environment_changed",
                )
            path = store.generation_path(generation)
            from .wheels import verify_tree

            verify_tree(path, generation["files"])
            sys.path.append(str(path / "site-packages"))
            importlib.invalidate_caches()
            _owner = key
        _captured[key] = identity
        return identity
