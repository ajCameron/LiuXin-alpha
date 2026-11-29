"""Plugin-facing clients of the central named preferences service.

The transport protocol matches Core's local and remote clients without importing
Core. Construction binds an exact profile. Reads use the last captured snapshot;
commands change future settings and explicit refresh adopts a newer revision.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, Protocol
from uuid import uuid4

from .models import (
    PreferenceError,
    PreferenceScope,
    PreferenceSnapshot,
    literal_copy,
    profile_name,
)


class PreferenceTransport(Protocol):
    """The named operations supplied by a host, with its established authority."""

    def query(self, name: str, payload: dict[str, Any] | None = None) -> Any: ...
    def command(
        self,
        name: str,
        payload: dict[str, Any] | None = None,
        *,
        command_id: str | None = None,
    ) -> Any: ...


class CapturedPluginPreferences:
    """Read-only operation settings; writes explicitly require a live host client."""

    durable_writes = False

    def __init__(self, snapshot: PreferenceSnapshot | Mapping[str, Any]) -> None:
        self._snapshot = PreferenceSnapshot(
            snapshot.document()
            if isinstance(snapshot, PreferenceSnapshot)
            else snapshot
        )

    @property
    def scope(self) -> PreferenceScope:
        return self._snapshot.scope

    @property
    def application(self) -> dict[str, Any]:
        """Return only the shared host settings declared for this contribution."""
        return self._snapshot.application

    def snapshot(self) -> PreferenceSnapshot:
        return PreferenceSnapshot(
            {**self._snapshot.document(), "durable_writes": self.durable_writes}
        )

    def get(self, key: str, default: Any = None) -> Any:
        values = self._snapshot.values
        return values[key] if key in values else literal_copy(default)

    def update(
        self, values: Mapping[str, Any], *, command_id: str | None = None
    ) -> dict[str, Any]:
        raise PreferenceError(
            "Captured settings cannot persist changes; use an authorized Core client.",
            "preferences_read_only",
        )

    def set(
        self, key: str, value: Any, *, command_id: str | None = None
    ) -> dict[str, Any]:
        return self.update({key: value}, command_id=command_id)

    def reset(
        self, keys: list[str] | None = None, *, command_id: str | None = None
    ) -> dict[str, Any]:
        raise PreferenceError(
            "Captured settings cannot reset persistent values.", "preferences_read_only"
        )

    def refresh(self) -> PreferenceSnapshot:
        """Return the retained snapshot without silently rereading another scope."""
        return self.snapshot()


class PluginPreferencesClient(CapturedPluginPreferences):
    """A namespace-bound Core client with cheap captured reads and explicit writes."""

    durable_writes = True

    def __init__(self, transport: PreferenceTransport, scope: PreferenceScope) -> None:
        self._transport = transport
        super().__init__(transport.query("preferences.describe", scope.payload()))
        if (
            self.scope.contribution != scope.contribution
            or self.scope.instance != scope.instance
            or scope.profile is not None
            and self.scope.profile != scope.profile
        ):
            raise PreferenceError(
                "Host returned settings for a different scope.",
                "configuration_conflict",
            )
        self.durable_writes = self._snapshot.document().get("durable_writes") is True

    def _change(
        self, operation: str, values: dict[str, Any], command_id: str | None
    ) -> dict[str, Any]:
        # Callers cannot replace scope by smuggling selector fields into values.
        if not self.durable_writes:
            raise PreferenceError(
                "This host client cannot persist settings.", "preferences_read_only"
            )
        return self._transport.command(
            "preferences." + operation,
            {
                **self.scope.payload(),
                "schema_revision": self._snapshot.document()["schema_revision"],
                "application_revision": self._snapshot.document()[
                    "application_revision"
                ],
                **values,
            },
            command_id=command_id or str(uuid4()),
        )

    def update(
        self, values: Mapping[str, Any], *, command_id: str | None = None
    ) -> dict[str, Any]:
        return self._change(
            "update",
            {
                "values": literal_copy(dict(values)),
                "expected_revision": self._snapshot.revision,
            },
            command_id,
        )

    def reset(
        self, keys: list[str] | None = None, *, command_id: str | None = None
    ) -> dict[str, Any]:
        return self._change(
            "reset",
            {"keys": literal_copy(keys), "expected_revision": self._snapshot.revision},
            command_id,
        )

    def refresh(self) -> PreferenceSnapshot:
        refreshed = PreferenceSnapshot(
            self._transport.query("preferences.describe", self.scope.payload())
        )
        if refreshed.scope != self.scope:
            raise PreferenceError(
                "Host returned settings for a different scope.",
                "configuration_conflict",
            )
        self._snapshot = refreshed
        self.durable_writes = refreshed.document().get("durable_writes") is True
        return self.snapshot()

    def for_operation(self, values: Mapping[str, Any]) -> CapturedPluginPreferences:
        """Validate temporary overrides through Core without persisting profile edits."""
        document = self._transport.query(
            "preferences.capture",
            {
                **self.scope.payload(),
                "values": literal_copy(dict(values)),
                "expected_revision": self._snapshot.revision,
                "schema_revision": self._snapshot.document()["schema_revision"],
                "application_revision": self._snapshot.document()[
                    "application_revision"
                ],
            },
        )
        captured = CapturedPluginPreferences(document)
        if captured.scope != self.scope:
            raise PreferenceError(
                "Host returned settings for a different scope.",
                "configuration_conflict",
            )
        return captured

    def profiles(self) -> dict[str, Any]:
        return self._transport.query("preferences.profiles.list", self.scope.payload())

    def with_profile(self, name: str) -> PluginPreferencesClient:
        return PluginPreferencesClient(
            self._transport,
            PreferenceScope(
                self.scope.contribution, self.scope.instance, profile_name(name)
            ),
        )

    def create_profile(
        self, name: str, values: Mapping[str, Any], *, command_id: str | None = None
    ) -> dict[str, Any]:
        return self._change(
            "profiles.create",
            {
                "profile": profile_name(name),
                "values": literal_copy(dict(values)),
                "expected_revision": None,
            },
            command_id,
        )

    def select_profile(
        self, name: str, *, expected_revision: str | None, command_id: str | None = None
    ) -> dict[str, Any]:
        """Select the profile for future clients; this client's profile remains bound."""
        return self._change(
            "profiles.select",
            {"profile": profile_name(name), "expected_revision": expected_revision},
            command_id,
        )

    def delete_profile(self, *, command_id: str | None = None) -> dict[str, Any]:
        """Retire this inactive profile; retained worker snapshots stay readable."""
        return self._change(
            "profiles.delete",
            {"expected_revision": self._snapshot.revision},
            command_id,
        )
