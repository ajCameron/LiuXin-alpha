"""Durable provider policy, independent of Core, jobs and concrete plugins."""

import json
import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from .models import PluginManagementError, plugin_id


def _check_tables(connection: sqlite3.Connection) -> set[str]:
    """Distinguish an uninitialized component from loss of committed policy/receipts."""
    names = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'"
        )
    }
    if bool("policy" in names) != bool("commands" in names):
        raise PluginManagementError(
            "Plugin policy component is incomplete; restore its retained state.",
            "plugin_policy_unavailable",
        )
    return names


class PluginPolicy:
    """Capture a policy path once; absent policy permits existing explicit users.

    Reads never create directories or databases. Writes are serialized by SQLite;
    the same file is reopened by independent workers. Disabling a contribution
    dominates every instance override. This is admission policy, not cancellation.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path).resolve()

    @contextmanager
    def transaction(self) -> Generator[sqlite3.Connection]:
        """Open an exclusive writer transaction and create the component if needed."""
        self.path.parent.mkdir(parents=True, exist_ok=True)
        try:
            descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(descriptor)
        connection = sqlite3.connect(self.path, timeout=30)
        connection.row_factory = sqlite3.Row
        try:
            _check_tables(connection)
            connection.executescript("""
                BEGIN IMMEDIATE;
                CREATE TABLE IF NOT EXISTS policy (
                    id TEXT PRIMARY KEY, enabled INTEGER NOT NULL, revision INTEGER NOT NULL
                );
                CREATE TABLE IF NOT EXISTS commands (
                    id TEXT PRIMARY KEY, target TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    intent TEXT NOT NULL, receipt TEXT
                );
                COMMIT;
            """)
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.commit()
        except BaseException:
            connection.rollback()
            raise
        finally:
            connection.close()

    def states(
        self, identities: tuple[str, ...] | None = None
    ) -> dict[str, tuple[bool, int]]:
        """Read desired overrides without creating a missing policy component."""
        if identities == () or not self.path.exists():
            return {}
        connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            if "policy" not in _check_tables(connection):
                return {}
            sql = "SELECT id, enabled, revision FROM policy"
            if identities is not None:
                sql += " WHERE id IN (" + ",".join("?" for _ in identities) + ")"
            return {
                row[0]: (bool(row[1]), int(row[2]))
                for row in connection.execute(sql, identities or ())
            }
        finally:
            connection.close()

    def reason(self, contribution: str, instance: str | None = None) -> str | None:
        """Return a stable reason for refusing a new operation, or None to admit."""
        identities = (plugin_id("provider", contribution),) + (
            () if instance is None else (plugin_id("source", instance),)
        )
        states = self.states(identities)
        for identity in identities:
            if not states.get(identity, (True, 0))[0]:
                return f"Plugin policy disables {identity}"
        return None

    def require(self, contribution: str, instance: str | None = None) -> None:
        """Refuse entry before loading plugin code or opening a source."""
        reason = self.reason(contribution, instance)
        if reason:
            raise PluginManagementError(reason, "plugin_disabled")

    def outcome(self, command_id: str) -> dict[str, object] | None:
        """Read historical command evidence without executing or replaying intent."""
        if not self.path.exists():
            return None
        connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            if "commands" not in _check_tables(connection):
                return None
            row = connection.execute(
                "SELECT receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row is None:
                return None
            return (
                {"command_id": command_id, "state": "pending"}
                if row[0] is None
                else json.loads(row[0])
            )
        finally:
            connection.close()

    def replay(self, command_id: str, fingerprint: str) -> dict[str, object] | None:
        """Return a completed matching receipt without consulting current schemas."""
        if not self.path.exists():
            return None
        connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            if "commands" not in _check_tables(connection):
                return None
            row = connection.execute(
                "SELECT fingerprint,receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row is None:
                return None
            if row[0] != fingerprint:
                raise PluginManagementError(
                    "Command identity already names different input.",
                    "command_conflict",
                )
            if row[1] is None:
                return None
            receipt = json.loads(row[1])
            if receipt["state"] == "failed":
                raise PluginManagementError(
                    receipt["error"]["message"], receipt["error"]["code"]
                )
            return {**receipt, "replayed": True}
        finally:
            connection.close()
