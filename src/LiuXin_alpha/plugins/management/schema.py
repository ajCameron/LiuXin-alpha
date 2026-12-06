"""Read package-owned JSON descriptors without importing entry points."""

import json
import math
from typing import Any
from urllib.parse import quote

from liuxin_alpha_plugins.registry import PluginRegistryError, RegistrySnapshot

from .models import PluginManagementError

GROUP = "liuxin.provider_descriptors"


def descriptor(
    name: str, *, snapshot: RegistrySnapshot | None = None
) -> dict[str, Any]:
    """Inspect the same captured declaration used for implementation resolution."""
    from liuxin_alpha_plugins.registry.packages import provider_snapshot

    try:
        item = (snapshot if snapshot is not None else provider_snapshot()).registration(
            "provider:" + quote(name, safe="")
        )
        if item.descriptor_error or item.descriptor_json is None:
            raise PluginRegistryError(
                item.descriptor_error or "Invalid provider descriptor."
            )
        return json.loads(item.descriptor_json)
    except PluginRegistryError as exc:
        raise PluginManagementError(str(exc), exc.code) from exc


def validate(
    name: str, options: object, *, snapshot: RegistrySnapshot | None = None
) -> dict[str, Any]:
    """Validate managed options and apply declared defaults without opening sources."""
    from LiuXin_alpha.plugins.provider_sources import _validate_options

    if not isinstance(options, dict):
        raise PluginManagementError("Provider options must be an object.")
    try:
        result = json.loads(json.dumps(options, allow_nan=False))
        _validate_options(result)
    except TypeError, ValueError:
        raise PluginManagementError(
            "Invalid options; credentials require environment references."
        ) from None
    spec = descriptor(name, snapshot=snapshot)
    fields = spec["fields"]
    if not spec.get("additional_options", False) and result.keys() - fields.keys():
        raise PluginManagementError("Unknown provider configuration field.")
    for key, field in fields.items():
        if key not in result:
            if "default" in field:
                result[key] = field["default"]
            elif field.get("required"):
                raise PluginManagementError(f"Required configuration field: {key}")
            else:
                continue
        value = result[key]
        kind = field.get("type")
        valid = (
            (kind == "string" and isinstance(value, str) and bool(value))
            or (kind == "boolean" and type(value) is bool)
            or (kind == "integer" and type(value) is int)
            or (
                kind == "number"
                and isinstance(value, (int, float))
                and not isinstance(value, bool)
                and math.isfinite(value)
            )
            or (
                kind == "array"
                and isinstance(value, list)
                and all(isinstance(item, str) for item in value)
            )
        )
        if not valid or ("enum" in field and value not in field["enum"]):
            raise PluginManagementError(f"Invalid configuration field: {key}")
        if "minimum" in field and value < field["minimum"]:
            raise PluginManagementError(f"Configuration field below minimum: {key}")
    # Validate defaults as well, and bound the serialized document before any write.
    _validate_options(result)
    if len(json.dumps(result).encode()) > 32768:
        raise PluginManagementError("Provider configuration is oversized.")
    return result
