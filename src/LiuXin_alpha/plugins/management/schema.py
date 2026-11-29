"""Read package-owned JSON descriptors without importing entry points."""

import json
import math
from importlib import metadata
from pathlib import PurePosixPath
from typing import Any

from .models import PluginManagementError

GROUP = "liuxin.provider_descriptors"


def descriptor(name: str) -> dict[str, Any]:
    """Read an optional bounded manifest belonging to the selected distribution.

    Descriptor entry-point values are package-relative JSON paths, not Python
    objects. They are never loaded. Ambiguous or invalid declarations fail closed.
    """
    providers = tuple(
        ep for ep in metadata.entry_points(group="liuxin.providers") if ep.name == name
    )
    entries = tuple(ep for ep in metadata.entry_points(group=GROUP) if ep.name == name)
    if len(providers) != 1:
        raise PluginManagementError(
            "Provider contribution is missing or ambiguous.", "plugin_unavailable"
        )
    if not entries:
        return {
            "version": 1,
            "name": name,
            "fields": {},
            "additional_options": True,
            "capabilities": [],
            "limited": True,
        }
    if len(entries) != 1:
        raise PluginManagementError(
            "Provider descriptor is ambiguous.", "plugin_unavailable"
        )
    entry = entries[0]
    package, separator, filename = entry.value.partition(":")
    if not separator:
        raise PluginManagementError(
            "Invalid provider descriptor location.", "plugin_unavailable"
        )
    path = PurePosixPath(package.replace(".", "/")) / filename
    dist = entry.dist
    owner = providers[0].dist
    if (
        dist is None
        or owner is None
        or dist.metadata["Name"] != owner.metadata["Name"]
        or path.is_absolute()
        or ".." in path.parts
        or path.suffix != ".json"
        or str(path) not in {str(file) for file in dist.files or ()}
    ):
        raise PluginManagementError(
            "Invalid provider descriptor ownership.", "plugin_unavailable"
        )
    try:
        with open(str(dist.locate_file(path)), "rb") as stream:
            raw = stream.read(65537)
        if len(raw) > 65536:
            raise ValueError()
        value = json.loads(raw)
        if (
            value.get("version") != 1
            or value.get("name") != name
            or not isinstance(value.get("fields"), dict)
        ):
            raise ValueError()
        if not isinstance(value.get("capabilities", []), list) or not all(
            isinstance(item, str) for item in value.get("capabilities", [])
        ):
            raise ValueError()
        for key, field in value["fields"].items():
            if (
                not isinstance(key, str)
                or not isinstance(field, dict)
                or field.get("type")
                not in ("string", "boolean", "integer", "number", "array")
            ):
                raise ValueError()
        return value
    except OSError, ValueError, TypeError, AttributeError:
        raise PluginManagementError(
            "Invalid provider descriptor.", "plugin_unavailable"
        ) from None


def validate(name: str, options: object) -> dict[str, Any]:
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
    spec = descriptor(name)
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
