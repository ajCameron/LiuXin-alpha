"""Transactional plugin profiles in the existing plugin management component.

Profile state and command receipts commit together. Reads of an unconfigured
namespace are passive. Retired profiles retain their history; command replay
returns the original receipt without replaying effects on newer settings.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any
from uuid import uuid4

from liuxin_alpha_plugins.preferences.models import (
    PreferenceError,
    PreferenceScope,
    literal_copy,
)

from LiuXin_alpha.plugins.management.policy import PluginPolicy


def namespace(scope: PreferenceScope) -> str:
    """Encode both identity components without delimiter collisions."""
    return json.dumps([scope.contribution, scope.instance], separators=(",", ":"))


def digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, allow_nan=False).encode()
    ).hexdigest()


class PreferenceStore:
    """Store profile overrides and selection using the host's policy/receipt ledger."""

    def __init__(self, policy: PluginPolicy) -> None:
        self.policy = policy

    @staticmethod
    def _present(connection: sqlite3.Connection) -> bool:
        from LiuXin_alpha.plugins.management.policy import _check_tables

        _check_tables(connection)
        names = {
            row[0]
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            )
        }
        found = names & {"preference_profiles", "preference_selections"}
        lost_profiles = (
            not found
            and "commands" in names
            and connection.execute(
                "SELECT 1 FROM commands WHERE target LIKE 'preferences:%' LIMIT 1"
            ).fetchone()
            is not None
        )
        if len(found) == 1 or lost_profiles:
            raise PreferenceError(
                "Plugin preference component is incomplete.", "preferences_unavailable"
            )
        return bool(found)

    @contextmanager
    def _read(self) -> Iterator[sqlite3.Connection | None]:
        if not self.policy.path.exists():
            yield None
            return
        connection = sqlite3.connect(self.policy.path.as_uri() + "?mode=ro", uri=True)
        connection.row_factory = sqlite3.Row
        try:
            connection.execute("BEGIN")
            yield connection if self._present(connection) else None
        finally:
            connection.close()

    @staticmethod
    def _install(connection: sqlite3.Connection) -> None:
        PreferenceStore._present(connection)
        connection.execute("""CREATE TABLE IF NOT EXISTS preference_profiles (
            namespace TEXT NOT NULL, name TEXT NOT NULL, revision TEXT NOT NULL,
            values_json TEXT NOT NULL, deleted INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(namespace, name))""")
        connection.execute("""CREATE TABLE IF NOT EXISTS preference_selections (
            namespace TEXT PRIMARY KEY, name TEXT NOT NULL, revision TEXT NOT NULL)""")

    @staticmethod
    def _state(
        connection: sqlite3.Connection | None, scope: PreferenceScope
    ) -> dict[str, Any]:
        owner = namespace(scope)
        selection = (
            None
            if connection is None
            else connection.execute(
                "SELECT name,revision FROM preference_selections WHERE namespace=?",
                (owner,),
            ).fetchone()
        )
        selected = "default" if selection is None else selection["name"]
        name = scope.profile or selected
        row = (
            None
            if connection is None
            else connection.execute(
                "SELECT * FROM preference_profiles WHERE namespace=? AND name=?",
                (owner, name),
            ).fetchone()
        )
        if (row is None and name != "default") or (row is not None and row["deleted"]):
            raise PreferenceError("Settings profile does not exist.", "not_found")
        return {
            "profile": name,
            "revision": None if row is None else row["revision"],
            "overrides": {} if row is None else json.loads(row["values_json"]),
            "selected": selected,
            "selection_revision": None if selection is None else selection["revision"],
        }

    def read(self, scope: PreferenceScope) -> dict[str, Any]:
        """Read one concrete profile and the selector from a single SQLite snapshot."""
        with self._read() as connection:
            return self._state(connection, scope)

    def profiles(self, scope: PreferenceScope) -> dict[str, Any]:
        with self._read() as connection:
            current = self._state(
                connection, PreferenceScope(scope.contribution, scope.instance)
            )
            rows = (
                []
                if connection is None
                else [
                    dict(row)
                    for row in connection.execute(
                        "SELECT name,revision FROM preference_profiles WHERE namespace=? AND deleted=0 ORDER BY name",
                        (namespace(scope),),
                    )
                ]
            )
            if not any(row["name"] == "default" for row in rows):
                rows.insert(0, {"name": "default", "revision": None})
            return {
                "profiles": rows,
                "selected": current["selected"],
                "selection_revision": current["selection_revision"],
            }

    def change(
        self,
        scope: PreferenceScope,
        operation: str,
        payload: dict[str, Any],
        command_id: str,
        validate: Callable[[dict[str, Any]], None],
    ) -> dict[str, Any]:
        """Apply a validated profile mutation and its receipt in one transaction.

        ``validate`` checks the complete proposed overrides against the host's
        declared schema/dependencies. It must not publish external effects.
        """
        if (
            not isinstance(command_id, str)
            or not command_id.strip()
            or len(command_id) > 200
            or "\x00" in command_id
        ):
            raise PreferenceError("Invalid command identity.")
        if operation not in {
            "update",
            "reset",
            "profiles.create",
            "profiles.select",
            "profiles.delete",
        }:
            raise PreferenceError("Unknown plugin preference mutation.")
        if "expected_revision" not in payload:
            raise PreferenceError("An expected settings revision is required.")
        request = literal_copy(payload)
        fingerprint = digest([operation, scope.payload(), request])
        owner = namespace(scope)
        with self.policy.transaction() as connection:
            self._install(connection)
            old = connection.execute(
                "SELECT fingerprint,receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if old is not None:
                if old["fingerprint"] != fingerprint:
                    raise PreferenceError(
                        "Command identity already names different input.",
                        "command_conflict",
                    )
                if old["receipt"] is None:
                    raise PreferenceError(
                        "Command has an unresolved intent.", "command_pending"
                    )
                return {**json.loads(old["receipt"]), "replayed": True}
            if operation == "profiles.create":
                if (
                    connection.execute(
                        "SELECT count(*) + (CASE WHEN count(CASE WHEN name='default' THEN 1 END)=0 THEN 1 ELSE 0 END) FROM preference_profiles WHERE namespace=?",
                        (owner,),
                    ).fetchone()[0]
                    >= 64
                ):
                    raise PreferenceError(
                        "The profile limit was reached.", "profile_limit"
                    )
                if scope.profile is None or scope.profile == "default":
                    raise PreferenceError("Create requires a new named profile.")
                if (
                    request["expected_revision"] is not None
                    or connection.execute(
                        "SELECT 1 FROM preference_profiles WHERE namespace=? AND name=?",
                        (owner, scope.profile),
                    ).fetchone()
                ):
                    raise PreferenceError(
                        "Settings profile already exists or was retired.",
                        "configuration_conflict",
                    )
                current = {"profile": scope.profile, "revision": None, "overrides": {}}
            else:
                current = self._state(connection, scope)
            actual = (
                current.get("selection_revision")
                if operation == "profiles.select"
                else current["revision"]
            )
            if request["expected_revision"] != actual:
                raise PreferenceError(
                    "Plugin preferences changed; inspect the current revision.",
                    "configuration_conflict",
                )
            revision = uuid4().hex
            if operation == "profiles.select":
                validate(current["overrides"])
                connection.execute(
                    "INSERT INTO preference_selections VALUES (?,?,?) ON CONFLICT(namespace) DO UPDATE SET name=excluded.name,revision=excluded.revision",
                    (owner, current["profile"], revision),
                )
            elif operation == "profiles.delete":
                if current["profile"] in ("default", current["selected"]):
                    raise PreferenceError(
                        "The default or selected profile cannot be deleted.",
                        "profile_in_use",
                    )
                connection.execute(
                    "UPDATE preference_profiles SET deleted=1,revision=? WHERE namespace=? AND name=?",
                    (revision, owner, current["profile"]),
                )
            else:
                values = current["overrides"]
                if operation in ("update", "profiles.create"):
                    changes = request.get("values")
                    if not isinstance(changes, dict):
                        raise PreferenceError("Preference updates must be an object.")
                    values.update(changes)
                else:
                    keys = request.get("keys")
                    if keys is None:
                        values.clear()
                    elif (
                        not isinstance(keys, list)
                        or len(keys) > 128
                        or any(not isinstance(key, str) for key in keys)
                    ):
                        raise PreferenceError(
                            "Reset keys must be a bounded string array."
                        )
                    else:
                        for key in keys:
                            values.pop(key, None)
                validate(values)
                values = literal_copy(values)
                connection.execute(
                    "INSERT INTO preference_profiles VALUES (?,?,?,?,0) ON CONFLICT(namespace,name) DO UPDATE SET revision=excluded.revision,values_json=excluded.values_json",
                    (owner, current["profile"], revision, json.dumps(values)),
                )
            result = {
                "command_id": command_id,
                "operation": "preferences." + operation,
                "state": "succeeded",
                "target": {
                    "contribution": scope.contribution,
                    "instance": scope.instance,
                    "profile": current["profile"],
                },
                "revision": revision,
                "durable": True,
                "effective": "explicit_refresh_or_future_operation",
                "replayed": False,
            }
            connection.execute(
                "INSERT INTO commands VALUES (?,?,?,?,?)",
                (
                    command_id,
                    "preferences:" + owner,
                    fingerprint,
                    json.dumps({"operation": operation}),
                    json.dumps(result),
                ),
            )
            return result
