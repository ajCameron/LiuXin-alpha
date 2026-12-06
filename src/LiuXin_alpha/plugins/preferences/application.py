"""Translate explicit application plugin declarations into the neutral settings schema."""

from typing import Any

from liuxin_alpha_plugins.preferences.models import PreferenceError, literal_copy
from liuxin_alpha_plugins.preferences.schema import PreferenceDeclaration

from LiuXin_alpha.plugins.management.models import plugin_id


def declaration_for(plugin: type) -> PreferenceDeclaration:
    """Read an already selected class without constructing it or opening settings.

    Native classes declare ``preference_fields``. The explicit metadata-source
    adapter translates its existing Option records; other plugin families do not
    accidentally interpret similarly named conversion options as preferences.
    """
    native = getattr(plugin, "preference_fields", None)
    fields: dict[str, Any] = {} if native is None else literal_copy(native)
    if getattr(plugin, "legacy_preference_component", None) == "metadata_sources":
        fields.setdefault(
            "ignore_fields",
            {"type": "array", "items": {"type": "string"}, "default": []},
        )
        if native is None:
            kinds = {
                "bool": "boolean",
                "number": "number",
                "string": "string",
                "choices": "string",
            }
            for option in plugin.options:
                if option.type not in kinds:
                    raise PreferenceError("Unsupported legacy plugin preference type.")
                spec: dict[str, Any] = {"type": kinds[option.type]}
                if option.default is not None:
                    spec["default"] = option.default
                if option.type == "choices":
                    spec["enum"] = list(option.choices or ())
                fields[option.name] = spec
    return PreferenceDeclaration(
        plugin_id("application", plugin.name),
        fields,
        application_keys=tuple(getattr(plugin, "preference_application_keys", ())),
        version=getattr(plugin, "preference_schema_version", 1),
    )
