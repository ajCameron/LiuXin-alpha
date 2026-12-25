"""Remove an installed plugin without needing its implementation.

A prompt plugin guards writes to its tables, so a catalogue whose plugin code has
been lost refuses those writes. Removal is the way out, and therefore reads only
what the catalogue itself recorded about the plugin.
"""

from __future__ import annotations

import hashlib
import json
from contextlib import closing
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.databases.maintenance.capture import remove_capture
from LiuXin_alpha.databases.maintenance.errors import MaintenanceFailure
from LiuXin_alpha.databases.maintenance.rebuild import CHECKPOINT_PREFIX

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.api.database.driver_types import SQLConnection

    from LiuXin_alpha.databases.maintenance.runtime import MaintenanceRuntime


def _count(
    runtime: MaintenanceRuntime,
    connection: SQLConnection,
    table: str,
    plugin_id: str,
    condition: str = "",
) -> int:
    """Count one plugin's rows in a maintenance table."""
    row = connection.execute(
        f"SELECT COUNT(*) FROM {runtime.table(table)} WHERE plugin_id=?{condition}",
        (plugin_id,),
    ).fetchone()
    assert row is not None, "COUNT must produce one row"
    return row[0]


def _checkpoints(
    runtime: MaintenanceRuntime, connection: SQLConnection, plugin_id: str
) -> list[str]:
    """Return the keys of saved rebuilds that include this plugin."""
    saved = connection.execute(
        f"SELECT key, value FROM {runtime.table('maintenance_metadata')} "
        "WHERE key LIKE ? ORDER BY key",
        (CHECKPOINT_PREFIX + "%",),
    ).fetchall()
    return [key for key, value in saved if plugin_id in json.loads(value)["plugins"]]


def _plan(
    runtime: MaintenanceRuntime, connection: SQLConnection, plugin_id: str
) -> dict[str, Any]:
    """Describe what removal would discard, and what prevents it."""
    if not runtime._refresh(connection):
        raise ValueError("Maintenance is not installed in this catalogue")
    installed = runtime._installed.get(plugin_id)
    if installed is None:
        raise ValueError(f"Maintenance plugin is not installed: {plugin_id}")
    subscriptions = connection.execute(
        f"SELECT table_name, plugin_id FROM {runtime.table('maintenance_subscriptions')} "
        "ORDER BY table_name"
    ).fetchall()
    tables = [table for table, owner in subscriptions if owner == plugin_id]
    shared = {table for table, owner in subscriptions if owner != plugin_id}
    return {
        "plugin_id": plugin_id,
        "version": installed["version"],
        "mode": installed["mode"],
        "enabled": bool(installed["enabled"]),
        "expected_definition": hashlib.sha256(
            installed["definition_json"].encode()
        ).hexdigest(),
        "tables": tables,
        "uncaptured_tables": [table for table in tables if table not in shared],
        "discarded_pending": _count(
            runtime,
            connection,
            "maintenance_obligations",
            plugin_id,
            " AND completed_ms IS NULL",
        ),
        "discarded_projections": _count(
            runtime, connection, "maintenance_projections", plugin_id
        ),
        "discarded_rebuilds": [
            key.removeprefix(CHECKPOINT_PREFIX)
            for key in _checkpoints(runtime, connection, plugin_id)
        ],
        "blockers": [
            f"Uninstall the dependent plugin first: {name}"
            for name, row in sorted(runtime._installed.items())
            if plugin_id in json.loads(row["dependencies_json"])
        ],
    }


def uninstall_plugin(
    runtime: MaintenanceRuntime,
    plugin_id: str,
    *,
    expected_definition: str | None = None,
    dry_run: bool = True,
) -> dict[str, Any]:
    """Preview by default; otherwise remove the plugin in one transaction.

    This deletes the plugin's registration, subscriptions, pending and completed
    deliveries, stored projections, upgrade receipt, and any rebuild checkpoint
    that includes it. It removes capture triggers from tables that no other plugin
    watches. Anything the plugin wrote to other tables stays, and so do the source
    rows. Captured changes stay until the journal is pruned.

    A checkpoint can't outlive the projections it describes: after a reinstall it
    would report a finished rebuild although nothing had been rebuilt.
    """
    if type(dry_run) is not bool:
        raise ValueError("dry_run must be a boolean")
    if dry_run:
        with (
            closing(runtime.driver.get_connection()) as connection,
            runtime._internal(),
        ):
            return {**_plan(runtime, connection, plugin_id), "dry_run": True}
    with runtime.unit() as connection, runtime._lock, runtime._internal():
        plan = _plan(runtime, connection, plugin_id)
        if expected_definition not in (None, plan["expected_definition"]):
            raise MaintenanceFailure("Installed declaration changed since preview")
        if plan["blockers"]:
            raise MaintenanceFailure("; ".join(plan["blockers"]))
        for key in (
            *_checkpoints(runtime, connection, plugin_id),
            "upgrade:" + plugin_id,
        ):
            connection.execute(
                f"DELETE FROM {runtime.table('maintenance_metadata')} WHERE key=?",
                (key,),
            ).close()
        # maintenance_plugins is last because the others refer to it.
        for table in (
            "maintenance_projections",
            "maintenance_obligations",
            "maintenance_subscriptions",
            "maintenance_plugins",
        ):
            connection.execute(
                f"DELETE FROM {runtime.table(table)} WHERE plugin_id=?", (plugin_id,)
            ).close()
        for table in plan["uncaptured_tables"]:
            remove_capture(connection, table=table, schema=runtime.schema)
        runtime._refresh(connection)
        for opened in tuple(getattr(runtime.driver, "_open_connections", ())):
            opened._liuxin_maintenance_installed = None
        return {**plan, "dry_run": False}
