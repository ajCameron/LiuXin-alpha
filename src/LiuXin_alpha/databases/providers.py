"""Select complete database facades independently of their backend drivers.

Registrations are immutable and imports are lazy. Installed distributions can
advertise factories in ``liuxin.database_providers``; only the explicitly selected
factory is imported. The builtin ``python`` provider preserves the existing
Database implementation and all lower-level driver choices.
"""

from __future__ import annotations

import importlib
from collections.abc import Iterable, Mapping
from importlib.metadata import entry_points
from threading import RLock
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha_plugins.api.database.providers import DatabaseProviderRegistration

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.api.database.driver import DatabaseDriverAPI
    from LiuXin_alpha_plugins.api.database.providers import DatabaseFactoryAPI

    from LiuXin_alpha.databases.api.database_api.database_api import DatabaseAPI

ENTRY_POINT_GROUP = "liuxin.database_providers"
_REGISTRY_LOCK = RLock()
_REGISTRATIONS: dict[str, DatabaseProviderRegistration] = {}


class DatabaseProviderError(ValueError):
    """Report invalid provider declarations, collisions or unknown selectors."""


def _text(value: str, label: str) -> str:
    """Require nonempty text without interpreting it as executable code."""
    if not isinstance(value, str) or not value.strip():
        raise DatabaseProviderError(f"{label} must be a nonempty string")
    return value.strip()


def normalize_database_provider(name: str) -> str:
    """Normalize a provider lookup name without importing its implementation."""
    return _text(name, "Database provider").casefold()


def register_database_provider(
    name: str,
    *,
    factory_module: str,
    factory_attr: str = "Database",
    aliases: Iterable[str] = (),
) -> None:
    """Publish one immutable lazy factory and aliases atomically.

    Repeating an identical registration is harmless. Conflicts fail before any
    alias is published. Register process-local factories before opening a library;
    installed entry points also make providers available to fresh worker processes.
    """
    canonical = normalize_database_provider(name)
    if isinstance(aliases, (str, bytes)):
        raise DatabaseProviderError("Provider aliases must be an iterable of names")
    names = tuple(
        sorted({normalize_database_provider(a) for a in aliases} - {canonical})
    )
    registration = DatabaseProviderRegistration(
        canonical,
        _text(factory_module, "Factory module"),
        _text(factory_attr, "Factory attribute"),
        names,
    )
    with _REGISTRY_LOCK:
        for key in (canonical, *names):
            prior = _REGISTRATIONS.get(key)
            if prior is not None and prior != registration:
                raise DatabaseProviderError(
                    f"Database provider name already registered: {key!r}"
                )
        for key in (canonical, *names):
            _REGISTRATIONS[key] = registration


def get_database_provider(name: str = "python") -> DatabaseProviderRegistration:
    """Resolve a registered name or an installed factory without importing code."""
    key = normalize_database_provider(name)
    with _REGISTRY_LOCK:
        registration = _REGISTRATIONS.get(key)
    if registration is not None:
        return registration
    matches = [
        ep
        for ep in entry_points(group=ENTRY_POINT_GROUP)
        if normalize_database_provider(ep.name) == key
    ]
    if len(matches) > 1:
        raise DatabaseProviderError(
            f"Multiple installed database providers use {key!r}"
        )
    if not matches:
        raise DatabaseProviderError(f"Unknown database provider: {name!r}")
    selected = matches[0]
    if not selected.attr:
        raise DatabaseProviderError(
            f"Database provider {name!r} needs a module:factory entry point"
        )
    register_database_provider(
        key, factory_module=selected.module, factory_attr=selected.attr
    )
    with _REGISTRY_LOCK:
        return _REGISTRATIONS[key]


def get_registered_database_provider_names() -> tuple[str, ...]:
    """List passive builtin, registered and installed provider names."""
    with _REGISTRY_LOCK:
        names = {r.canonical_name for r in _REGISTRATIONS.values()}
    names.update(
        normalize_database_provider(ep.name)
        for ep in entry_points(group=ENTRY_POINT_GROUP)
    )
    return tuple(sorted(names))


def load_database_provider(name: str = "python") -> DatabaseFactoryAPI[DatabaseAPI]:
    """Load only the requested factory; import failures never select a fallback."""
    registration = get_database_provider(name)
    factory: object = importlib.import_module(registration.factory_module)
    for part in registration.factory_attr.split("."):
        factory = getattr(factory, part)
    if not callable(factory):
        raise DatabaseProviderError(
            f"Database provider {registration.canonical_name!r} is not callable"
        )
    return cast("DatabaseFactoryAPI[DatabaseAPI]", factory)


def open_database(
    metadata: dict[str, Any] | None = None,
    db_type: str = "SQLite",
    create: bool = False,
    backup: bool = True,
    existing_driver: DatabaseDriverAPI[DatabaseAPI] | None = None,
    enable_storage_manager: bool = False,
    strict_storage_manager_bootstrap: bool = False,
    storage_startup_on_add: bool = False,
    repair_bootstrap_rows: bool = True,
    enable_maintenance: bool = False,
    application_preferences: Mapping[str, Any] | None = None,
    *,
    database_provider: str = "python",
) -> DatabaseAPI:
    """Open the selected whole-database implementation with ordinary driver options.

    The factory receives exactly the existing Database constructor options. A
    selected provider owns construction failure cleanup; the caller owns a
    successful result. Unknown providers and import/construction failures propagate.
    Provider registration is not a runtime proof of semantic compatibility.
    """
    factory = load_database_provider(database_provider)
    return factory(
        metadata=metadata,
        db_type=db_type,
        create=create,
        backup=backup,
        existing_driver=existing_driver,
        enable_storage_manager=enable_storage_manager,
        strict_storage_manager_bootstrap=strict_storage_manager_bootstrap,
        storage_startup_on_add=storage_startup_on_add,
        repair_bootstrap_rows=repair_bootstrap_rows,
        enable_maintenance=enable_maintenance,
        application_preferences=application_preferences,
    )


register_database_provider("python", factory_module="LiuXin_alpha.databases.database")
