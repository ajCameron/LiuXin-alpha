"""Named references to canonical ProviderSources revisions, with recoverable edits.

Only immutable source documents contain options. A bounded index atomically names
profiles and the selected revision. Legacy active.json is read until the first
profile edit. All writers share ProviderSources' publication lock.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import unquote
from uuid import uuid4

from liuxin_alpha_plugins.preferences.models import (
    PreferenceError,
    PreferenceScope,
    literal_copy,
    profile_name,
)

from LiuXin_alpha.plugins.management.policy import PluginPolicy
from LiuXin_alpha.plugins.preferences.store import digest
from LiuXin_alpha.plugins.provider_sources import (
    ProviderSources,
    atomic_json,
    read_json,
)


def read_index(base: Path) -> dict[str, Any]:
    path = base / "profiles.json"
    if path.exists():
        index = read_json(path)
        try:
            if (
                type(index["version"]) is not int
                or index["version"] != 1
                or not isinstance(index["profiles"], dict)
                or len(index["profiles"]) > 64
            ):
                raise ValueError()
            profile_name(index["selected"])
            for name, entry in index["profiles"].items():
                profile_name(name)
                if not isinstance(entry, dict) or type(entry["deleted"]) is not bool:
                    raise ValueError()
                revision = entry["revision"]
                if revision is not None and (
                    not isinstance(revision, str)
                    or len(revision) != 64
                    or any(c not in "0123456789abcdef" for c in revision)
                ):
                    raise ValueError()
            if (
                index["profiles"][index["selected"]]["deleted"]
                or "default" not in index["profiles"]
            ):
                raise ValueError()
            return index
        except KeyError, ValueError, TypeError:
            raise PreferenceError(
                "Provider profile index is invalid.", "preferences_unavailable"
            ) from None
    if (base / "profiles-adopted.json").exists():
        raise PreferenceError(
            "Provider profile index is missing; restore retained state.",
            "preferences_unavailable",
        )
    legacy = base / "active.json"
    revision = read_json(legacy)["revision"] if legacy.exists() else None
    return {
        "version": 1,
        "selected": "default",
        "selection_revision": None,
        "profiles": {"default": {"revision": revision, "deleted": False}},
    }


def update_selected(base: Path, revision: str) -> None:
    """Update an adopted index; caller holds the source publication lock."""
    index = read_index(base)
    index["profiles"][index["selected"]]["revision"] = revision
    atomic_json(base / "profiles.json", index)


class ProviderProfileStore:
    """Retain commands before publishing a profile index; replay only pending intent."""

    def __init__(self, sources: ProviderSources, policy: PluginPolicy) -> None:
        self.sources, self.policy = sources, policy

    def _base(self, scope: PreferenceScope) -> Path:
        from liuxin_alpha_plugins.providers.api.models import token

        if scope.instance is None:
            raise PreferenceError(
                "Provider preferences require a configured instance identity."
            )
        token(scope.instance, "instance")
        return self.sources.directory / scope.instance

    def _state(self, scope: PreferenceScope, index: dict[str, Any]) -> dict[str, Any]:
        if scope.instance is None:
            raise PreferenceError("Provider preferences require an instance.")
        name = scope.profile or index["selected"]
        entry = index["profiles"].get(name)
        if entry is None or entry["deleted"]:
            raise PreferenceError("Settings profile does not exist.", "not_found")
        revision = entry["revision"]
        config = (
            None if revision is None else self.sources.get(scope.instance, revision)
        )
        if config is not None and config.plugin != unquote(scope.contribution[9:]):
            raise PreferenceError(
                "Instance belongs to a different provider contribution.",
                "configuration_conflict",
            )
        return {
            "profile": name,
            "revision": revision,
            "overrides": {} if config is None else dict(config.options),
            "selected": index["selected"],
            "selection_revision": index["selection_revision"],
        }

    def read(self, scope: PreferenceScope) -> dict[str, Any]:
        return self._state(scope, read_index(self._base(scope)))

    def profiles(self, scope: PreferenceScope) -> dict[str, Any]:
        index = read_index(self._base(scope))
        self._state(scope, index)
        return {
            "selected": index["selected"],
            "selection_revision": index["selection_revision"],
            "profiles": [
                {"name": name, "revision": item["revision"]}
                for name, item in sorted(index["profiles"].items())
                if not item["deleted"]
            ],
        }

    def change(
        self,
        scope: PreferenceScope,
        operation: str,
        payload: dict[str, Any],
        command_id: str,
        validate: Callable[[dict[str, Any]], None],
    ) -> dict[str, Any]:
        if (
            not isinstance(command_id, str)
            or not command_id.strip()
            or len(command_id) > 200
            or "\x00" in command_id
        ):
            raise PreferenceError("Invalid command identity.")
        request = literal_copy(payload)
        if "expected_revision" not in request:
            raise PreferenceError("An expected settings revision is required.")
        base = self._base(scope)
        assert scope.instance is not None
        fingerprint = digest([operation, scope.payload(), request])
        target = "source:" + scope.instance
        # Prepare under the same ledger lock as plugins.configure. Immutable
        # configuration publication is harmless if preparation is interrupted.
        with self.policy.transaction() as connection:
            row = connection.execute(
                "SELECT * FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row is not None:
                if row["fingerprint"] != fingerprint:
                    raise PreferenceError(
                        "Command identity already names different input.",
                        "command_conflict",
                    )
                if row["receipt"] is not None:
                    result = json.loads(row["receipt"])
                    if result["state"] == "failed":
                        raise PreferenceError(
                            result["error"]["message"], result["error"]["code"]
                        )
                    return {**result, "replayed": True}
                intent = json.loads(row["intent"])
            else:
                if connection.execute(
                    "SELECT 1 FROM commands WHERE target=? AND receipt IS NULL",
                    (target,),
                ).fetchone():
                    raise PreferenceError(
                        "Resume the pending source command first.", "command_pending"
                    )
                previous = read_index(base)
                self._state(
                    PreferenceScope(scope.contribution, scope.instance), previous
                )
                desired = literal_copy(previous)
                if operation == "profiles.create":
                    name = scope.profile
                    if (
                        name is None
                        or name in desired["profiles"]
                        or len(desired["profiles"]) >= 64
                    ):
                        raise PreferenceError(
                            "Profile exists, was retired, or the profile limit was reached.",
                            "configuration_conflict",
                        )
                    state = {"profile": name, "revision": None, "overrides": {}}
                else:
                    state = self._state(scope, desired)
                actual = (
                    state.get("selection_revision")
                    if operation == "profiles.select"
                    else state["revision"]
                )
                if actual != request["expected_revision"]:
                    raise PreferenceError(
                        "Provider settings changed; inspect the current revision.",
                        "configuration_conflict",
                    )
                name = state["profile"]
                if operation in ("update", "reset", "profiles.create"):
                    values = state["overrides"]
                    if operation == "reset":
                        keys = request.get("keys")
                        if keys is None:
                            values.clear()
                        elif (
                            not isinstance(keys, list)
                            or len(keys) > 128
                            or any(not isinstance(key, str) for key in keys)
                        ):
                            raise PreferenceError("Invalid preference reset keys.")
                        else:
                            for key in keys:
                                values.pop(key, None)
                    else:
                        if not isinstance(request.get("values"), dict):
                            raise PreferenceError(
                                "Preference updates must be an object."
                            )
                        values.update(request["values"])
                    validate(values)
                    config = self.sources.retain(
                        scope.instance, unquote(scope.contribution[9:]), values
                    )
                    desired["profiles"][name] = {
                        "revision": config.revision,
                        "deleted": False,
                    }
                    revision = config.revision
                elif operation == "profiles.select":
                    validate(state["overrides"])
                    desired["selected"] = name
                    desired["selection_revision"] = revision = uuid4().hex
                elif operation == "profiles.delete":
                    if name in ("default", desired["selected"]):
                        raise PreferenceError(
                            "The default or selected profile cannot be deleted.",
                            "profile_in_use",
                        )
                    desired["profiles"][name]["deleted"] = True
                    revision = state["revision"]
                else:
                    raise PreferenceError("Unknown preference mutation.")
                intent = {
                    "previous": digest(previous),
                    "desired": desired,
                    "receipt": {
                        "command_id": command_id,
                        "operation": "preferences." + operation,
                        "state": "succeeded",
                        "target": {
                            "contribution": scope.contribution,
                            "instance": scope.instance,
                            "profile": name,
                        },
                        "revision": revision,
                        "durable": True,
                        "effective": "explicit_refresh_or_future_operation",
                        "replayed": False,
                    },
                }
                connection.execute(
                    "INSERT INTO commands VALUES (?,?,?,?,NULL)",
                    (command_id, target, fingerprint, json.dumps(intent)),
                )
        with self.policy.transaction() as connection:
            row = connection.execute(
                "SELECT receipt FROM commands WHERE id=?", (command_id,)
            ).fetchone()
            if row[0] is not None:
                result = json.loads(row[0])
            else:
                result = intent["receipt"]
                # Source API users share this lock too. A later index edit is
                # never undone to complete an older interrupted command.
                with self.sources.publication_lock():
                    current = digest(read_index(base))
                    if current not in (intent["previous"], digest(intent["desired"])):
                        result = {
                            **result,
                            "state": "failed",
                            "error": {
                                "code": "configuration_conflict",
                                "message": "Source changed while command was interrupted.",
                            },
                        }
                    elif current != digest(intent["desired"]):
                        atomic_json(base / "profiles.json", intent["desired"])
                    if (
                        result["state"] == "succeeded"
                        and not (base / "profiles-adopted.json").exists()
                    ):
                        atomic_json(base / "profiles-adopted.json", {"version": 1})
                connection.execute(
                    "UPDATE commands SET receipt=? WHERE id=?",
                    (json.dumps(result), command_id),
                )
        if result["state"] == "failed":
            raise PreferenceError(result["error"]["message"], result["error"]["code"])
        return result
