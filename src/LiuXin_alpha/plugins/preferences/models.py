"""Bounded literal values and stable plugin settings identities."""

from __future__ import annotations

import hashlib
import json
import re
from collections.abc import Mapping
from copy import deepcopy
from dataclasses import dataclass
from typing import Any


class PreferenceError(ValueError):
    """A safe settings error whose code crosses local and remote boundaries."""

    def __init__(self, message: str, code: str = "invalid_preferences") -> None:
        super().__init__(message)
        self.code = code


def literal_copy(value: Any, *, limit: int = 32768) -> Any:
    """Detach bounded JSON data without coercing unsupported values or echoing them."""

    def check(item: Any, depth: int = 0) -> Any:
        if depth > 24:
            raise ValueError()
        if item is None or type(item) in (str, int, float, bool):
            return item
        if type(item) is list:
            return [check(child, depth + 1) for child in item]
        if isinstance(item, Mapping) and all(type(key) is str for key in item):
            return {key: check(child, depth + 1) for key, child in item.items()}
        raise ValueError()

    try:
        raw = json.dumps(check(value), allow_nan=False, sort_keys=True)
        if len(raw.encode()) > limit:
            raise ValueError()
        return json.loads(raw)
    except ValueError, TypeError, RecursionError, OverflowError:
        raise PreferenceError(
            "Settings must contain bounded literal JSON values."
        ) from None


def profile_name(value: object) -> str:
    """Validate a profile name independently of filesystem paths."""
    if not isinstance(value, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,79}", value
    ):
        raise PreferenceError("Invalid settings profile name.")
    return value


@dataclass(frozen=True, slots=True)
class PreferenceScope:
    """A contribution/instance identity within the selected host deployment."""

    contribution: str
    instance: str | None = None
    profile: str | None = None

    def __post_init__(self) -> None:
        if (
            not isinstance(self.contribution, str)
            or not self.contribution.strip()
            or len(self.contribution) > 200
            or "\x00" in self.contribution
        ):
            raise PreferenceError("Invalid plugin contribution identity.")
        if self.instance is not None and (
            not isinstance(self.instance, str)
            or not self.instance.strip()
            or len(self.instance) > 200
            or "\x00" in self.instance
        ):
            raise PreferenceError("Invalid plugin instance identity.")
        if self.profile is not None:
            profile_name(self.profile)

    def payload(self) -> dict[str, Any]:
        """Return a fresh request scope; this is a selector, never an authority claim."""
        return {
            "scope": "plugin",
            "contribution": self.contribution,
            "instance": self.instance,
            "profile": self.profile,
        }


class PreferenceSnapshot:
    """Detached effective settings captured with their profile and revision evidence."""

    def __init__(self, document: Mapping[str, Any]) -> None:
        self._document = literal_copy(dict(document), limit=262144)
        try:
            self._scope = PreferenceScope(**self._document["target"])
            if self._scope.profile is None:
                raise ValueError()
            for key in ("values", "application"):
                if not isinstance(self._document.get(key), dict):
                    raise ValueError()
            for key in (
                "revision",
                "selection_revision",
                "schema_revision",
                "application_revision",
            ):
                if (
                    key not in self._document
                    or self._document[key] is not None
                    and not isinstance(self._document[key], str)
                ):
                    raise ValueError()
        except KeyError, ValueError, TypeError:
            raise PreferenceError("Invalid captured plugin settings.") from None

    @property
    def scope(self) -> PreferenceScope:
        return self._scope

    @property
    def revision(self) -> str | None:
        return self._document["revision"]

    @property
    def selection_revision(self) -> str | None:
        return self._document["selection_revision"]

    @property
    def values(self) -> dict[str, Any]:
        return deepcopy(self._document["values"])

    @property
    def application(self) -> dict[str, Any]:
        return deepcopy(self._document.get("application", {}))

    def fingerprint(self) -> str:
        """Identify the full admitted context for operation recovery journals."""
        return hashlib.sha256(
            json.dumps(self._document, sort_keys=True, allow_nan=False).encode()
        ).hexdigest()

    def document(self) -> dict[str, Any]:
        """Return the literal representation suitable for a durable worker payload."""
        return deepcopy(self._document)
