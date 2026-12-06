"""Expose plugin administration through the shared, explicitly scoped manager."""

from __future__ import annotations

from typing import TYPE_CHECKING

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.plugins.management.models import PluginManagementError

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def plugins_query(runtime: CoreRuntime, query: CoreQuery) -> object:
    """Inspect passive plugin evidence or validate proposed configuration.

    :param runtime: Runtime with a captured plugin administration service.
    :param query: Named inventory or configuration inspection request.
    :return: Passive descriptions or a redacted configuration/validation result.
    """
    manager = runtime.plugin_manager
    try:
        if query.name == "plugins.packages.status":
            return manager.packages.status()
        if query.name == "plugins.packages.plan.get":
            return manager.packages.plan(query.payload["plan_id"])
        if query.name == "plugins.list":
            return {
                "plugins": manager.list(
                    **{
                        key: query.payload[key]
                        for key in ("family", "capability", "scope")
                        if key in query.payload
                    }
                )
            }
        if query.name == "plugins.describe":
            return manager.describe(query.payload["id"])
        if query.name == "plugins.configuration.get":
            return manager.configuration(query.payload["id"])
        if query.name == "plugins.configuration.validate":
            checked = manager.validate(
                query.payload["id"],
                plugin=query.payload.get("plugin"),
                options=query.payload.get("options"),
                customization=query.payload.get("customization"),
            )
            return {"valid": checked["valid"]}
        raise ValueError("Unknown plugin query")
    except PluginManagementError as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from None
    except KeyError, TypeError, ValueError, OSError:
        raise CoreDispatchError(
            "Invalid plugin inspection request.", code="invalid_payload"
        ) from None


def plugins_change(runtime: CoreRuntime, command: CoreCommand) -> object:
    """Persist desired plugin state with command identity and revision checks.

    :param runtime: Runtime with a captured plugin administration service.
    :param command: Enable, disable or configure intent, including its command ID.
    :return: Historical or newly committed receipt, including effective timing.
    """
    try:
        if command.name.startswith("plugins.packages."):
            return runtime.plugin_manager.packages.change(
                command.name.removeprefix("plugins.packages."),
                dict(command.payload),
                command.command_id,
            )
        return runtime.plugin_manager.change(
            command.name.removeprefix("plugins."),
            dict(command.payload),
            command.command_id,
        )
    except PluginManagementError as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from None
    except KeyError, TypeError, ValueError, OSError:
        raise CoreDispatchError(
            "Invalid plugin configuration request.", code="invalid_payload"
        ) from None
