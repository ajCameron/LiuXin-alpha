"""Explicit construction context for existing application/format plugin hosts.

There is no process-default client. Standalone format mechanics keep working
without Core. A host supplies a client before construction for a migrated plugin;
existing instances keep that client when another context is composed.
"""

from __future__ import annotations

from collections.abc import Iterator, MutableMapping
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any

from liuxin_alpha_plugins.preferences.client import CapturedPluginPreferences
from liuxin_alpha_plugins.preferences.models import PreferenceError

_current: ContextVar[CapturedPluginPreferences | None] = ContextVar(
    "plugin_initialization_preferences", default=None
)


@contextmanager
def initialization_preferences(
    client: CapturedPluginPreferences | None,
) -> Iterator[None]:
    """Bind one explicitly supplied client for a constructor and initialize hook."""
    token = _current.set(client)
    try:
        yield
    finally:
        _current.reset(token)


def initializing_preferences(contribution: str) -> CapturedPluginPreferences | None:
    client = _current.get()
    if client is not None and client.scope.contribution != contribution:
        raise PreferenceError("Host supplied preferences for a different contribution.")
    return client


class LegacyPreferencesAdapter(MutableMapping[str, Any]):
    """Adapt old mapping consumers to Core without keeping a second writable store.

    Legacy declarations may populate ``defaults`` during initialization. Effective
    values and persistence still come exclusively from the injected schema/client.
    Captured workers remain read-only. Explicit migration copies reviewed values
    through a normal Core update before composing an instance with this adapter.
    """

    def __init__(self, client: CapturedPluginPreferences) -> None:
        self.client = client
        self.defaults = client.snapshot().document().get("defaults", {})

    def __getitem__(self, key: str) -> Any:
        return self.client.snapshot().values[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self.client.snapshot().values)

    def __len__(self) -> int:
        return len(self.client.snapshot().values)

    def __setitem__(self, key: str, value: Any) -> None:
        self.client.set(key, value)
        self.client.refresh()

    def __delitem__(self, key: str) -> None:
        self.client.reset([key])
        self.client.refresh()

    def update(self, *args, **kwargs) -> None:
        self.client.update(dict(*args, **kwargs))
        self.client.refresh()

    def clear(self) -> None:
        """Reset overrides once; defaults remain readable without a deletion loop."""
        self.client.reset()
        self.client.refresh()
