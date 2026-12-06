"""Transport handlers for Core-owned plugin preferences."""

from __future__ import annotations

import sqlite3
from typing import TYPE_CHECKING, Any

from liuxin_alpha_plugins.preferences import PreferenceError

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.plugins.management.models import PluginManagementError

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def plugin_preferences_query(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Inspect a declared scope without opening its plugin or a catalogue.

    :param runtime: Runtime holding the central plugin preferences service.
    :param query: Named preference inspection with its scope selectors.
    :return: The scoped preference description or snapshot.
    """
    try:
        return runtime.plugin_preferences.query(query.name, dict(query.payload))
    except (PreferenceError, PluginManagementError) as error:
        raise CoreDispatchError(str(error), code=error.code) from None
    except ValueError, TypeError, KeyError, OSError, sqlite3.Error:
        raise CoreDispatchError(
            "Plugin preferences could not be inspected.", code="preferences_unavailable"
        ) from None


def plugin_preferences_change(
    runtime: CoreRuntime, command: CoreCommand
) -> dict[str, Any]:
    """Persist a checked mutation; uncertain I/O outcomes remain inspectable by ID.

    :param runtime: Runtime holding the central plugin preferences service.
    :param command: Named preference mutation with its scope and command ID.
    :return: The committed or replayed preference receipt.
    """
    try:
        return runtime.plugin_preferences.command(
            command.name, dict(command.payload), command_id=command.command_id
        )
    except (PreferenceError, PluginManagementError) as error:
        raise CoreDispatchError(str(error), code=error.code) from None
    except ValueError, TypeError, KeyError, OSError, sqlite3.Error:
        raise CoreDispatchError(
            "Plugin preferences were not confirmed; inspect the command outcome before retrying.",
            code="preferences_unavailable",
        ) from None


def inspect_alias(
    runtime: CoreRuntime, request: CoreQuery, *, one: bool
) -> dict[str, Any]:
    """Adapt existing get/list names to one scoped plugin snapshot."""
    from LiuXin_alpha.core.queries import CoreQuery

    from .payloads import _required_text

    payload = dict(request.payload)
    selectors: dict[str, Any] = {
        key: payload[key]
        for key in ("scope", "contribution", "instance", "profile")
        if key in payload
    }
    state = plugin_preferences_query(
        runtime, CoreQuery("preferences.describe", selectors)
    )
    if not one:
        return state
    key = _required_text(payload, "key")
    return {
        "scope": "plugin",
        "target": state["target"],
        "revision": state["revision"],
        "key": key,
        "exists": key in state["values"],
        "value": state["values"].get(key, payload.get("default")),
    }


def change_alias(
    runtime: CoreRuntime, request: CoreCommand, *, reset: bool
) -> dict[str, Any]:
    """Adapt single-key writes without weakening plugin scope authority or recovery."""
    from LiuXin_alpha.core.command_recovery import require_capability
    from LiuXin_alpha.core.commands import CoreCommand

    from .payloads import _required_text

    require_capability("admin")
    payload = dict(request.payload)
    key = _required_text(payload, "key")
    if not reset and "value" not in payload:
        raise CoreDispatchError("`value` is required.")
    adapted = {
        name: value for name, value in payload.items() if name not in ("key", "value")
    }
    adapted.update({"keys": [key]} if reset else {"values": {key: payload["value"]}})
    return plugin_preferences_change(
        runtime,
        CoreCommand(
            "preferences.reset" if reset else "preferences.update",
            adapted,
            command_id=request.command_id,
        ),
    )
