"""Passive declarations and validation for namespaced plugin settings."""

from __future__ import annotations

from collections.abc import Mapping
from copy import deepcopy
from typing import Any

from .models import PreferenceError, literal_copy


class PreferenceDeclaration:
    """Declare a contribution's fields, defaults and permitted host dependencies."""

    def __init__(
        self,
        contribution: str,
        fields: Mapping[str, Any],
        *,
        application_keys: tuple[str, ...] = (),
        version: int = 1,
    ) -> None:
        from .models import PreferenceScope

        PreferenceScope(contribution)
        self.contribution = contribution
        self._fields = literal_copy(dict(fields))
        self.application_keys = tuple(application_keys)
        self.version = version
        if type(version) is not int or version < 1:
            raise PreferenceError("Invalid preference schema version.")
        if (
            len(self._fields) > 128
            or len(set(self.application_keys)) != len(self.application_keys)
            or any(not isinstance(key, str) or not key for key in self.application_keys)
        ):
            raise PreferenceError("Invalid preference declaration.")
        for name, spec in self._fields.items():
            if (
                not name
                or len(name) > 200
                or not isinstance(spec, dict)
                or spec.get("type")
                not in ("string", "boolean", "integer", "number", "array", "object")
            ):
                raise PreferenceError("Invalid preference field declaration.")
            if (
                "application_default" in spec
                and spec["application_default"] not in self.application_keys
            ):
                raise PreferenceError(
                    "Inherited host setting must be explicitly declared."
                )
            if "items" in spec and (
                spec["type"] != "array" or spec["items"] != {"type": "string"}
            ):
                raise PreferenceError("Only string array items are supported.")
            if (
                "operation_override" in spec
                and type(spec["operation_override"]) is not bool
            ):
                raise PreferenceError(
                    "Operation override permission must be a boolean."
                )
            if "required" in spec and type(spec["required"]) is not bool:
                raise PreferenceError("Required must be a boolean.")
            for bound in ("minimum", "maximum"):
                if bound in spec and (
                    type(spec[bound]) not in (int, float)
                    or spec["type"] not in ("integer", "number")
                ):
                    raise PreferenceError("Invalid preference numeric constraint.")
            if "enum" in spec and not isinstance(spec["enum"], list):
                raise PreferenceError("Preference enum must be an array.")
            if "min_length" in spec and (
                spec["type"] != "string"
                or type(spec["min_length"]) is not int
                or spec["min_length"] < 0
            ):
                raise PreferenceError("Invalid preference string constraint.")
            if (
                "minimum" in spec
                and "maximum" in spec
                and spec["minimum"] > spec["maximum"]
            ):
                raise PreferenceError("Invalid preference numeric range.")
            if "default" in spec:
                self._validate_value(name, spec["default"])

    def document(self) -> dict[str, Any]:
        return {
            "version": self.version,
            "fields": deepcopy(self._fields),
            "application_keys": list(self.application_keys),
        }

    def _validate_value(self, key: str, value: Any) -> None:
        spec = self._fields[key]
        kind = spec["type"]
        valid = (
            kind == "string"
            and type(value) is str
            or kind == "boolean"
            and type(value) is bool
            or kind == "integer"
            and type(value) is int
            or kind == "number"
            and type(value) in (int, float)
            or kind == "array"
            and type(value) is list
            or kind == "object"
            and type(value) is dict
        )
        if (
            kind == "string"
            and isinstance(value, str)
            and len(value) < spec.get("min_length", 0)
        ):
            raise PreferenceError(
                "Preference string is shorter than its declared minimum."
            )
        if not valid or ("enum" in spec and value not in spec["enum"]):
            raise PreferenceError("Invalid value for a declared preference field.")
        if (
            "minimum" in spec
            and value < spec["minimum"]
            or "maximum" in spec
            and value > spec["maximum"]
        ):
            raise PreferenceError("Preference value is outside its declared range.")
        if (
            kind == "array"
            and isinstance(value, list)
            and spec.get("items", {}).get("type") == "string"
            and any(type(item) is not str for item in value)
        ):
            raise PreferenceError("Preference array must contain strings.")

    def validate(
        self,
        overrides: Mapping[str, Any],
        application: Mapping[str, Any],
        *,
        complete: bool = True,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Return effective values/defaults, with explicit host inheritance only."""
        copied = literal_copy(dict(overrides))
        if copied.keys() - self._fields.keys():
            raise PreferenceError("Unknown plugin preference field.")
        defaults: dict[str, Any] = {}
        for key, spec in self._fields.items():
            if "default" in spec:
                defaults[key] = deepcopy(spec["default"])
            inherited = spec.get("application_default")
            if inherited is not None and inherited in application:
                defaults[key] = literal_copy(application[inherited])
        values = {**defaults, **copied}
        for key, spec in self._fields.items():
            if key not in values:
                if complete and spec.get("required"):
                    raise PreferenceError("A required plugin preference is missing.")
                continue
            self._validate_value(key, values[key])
        # Reuse the managed-source credential/reference rules at the validation
        # boundary. Importing declarations does not import a source host.
        from LiuXin_alpha.utils.config.secret_references import (
            validate_secret_references,
        )

        try:
            validate_secret_references(values)
        except TypeError, ValueError:
            raise PreferenceError(
                "Plugin credentials require environment references."
            ) from None
        return literal_copy(values), literal_copy(defaults)
