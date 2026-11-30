"""Administrative settings endpoints shared by local and remote plugin clients."""

from LiuXin_alpha.core.description import CorePayloadFieldDescription
from LiuXin_alpha.core.program_endpoints.common import ProgramEndpointRegistrar, field
from LiuXin_alpha.core.program_endpoints.handlers import PluginPreferenceHandlers


def _scope() -> tuple[CorePayloadFieldDescription, ...]:
    return (
        field("scope", required=True, field_type="string"),
        field("contribution", required=True, field_type="string"),
        field("instance", field_type="string|null"),
        field("profile", field_type="string|null"),
    )


def install_queries(
    api: PluginPreferenceHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    for name in ("describe", "profiles.list", "capture"):
        runtime.register_query_handler(
            "preferences." + name,
            api.plugin_preferences_query,
            summary="Inspect declared plugin settings and profile revisions.",
            payload_fields=_scope()
            + (
                ()
                if name != "capture"
                else (
                    field("values", required=True, field_type="object"),
                    field("expected_revision", required=True, field_type="string|null"),
                    field("schema_revision", field_type="string"),
                    field("application_revision", field_type="string"),
                )
            ),
            tags=("preferences", "plugins", "read"),
            remote_capabilities=("admin",),
        )


def install_commands(
    api: PluginPreferenceHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    for name in (
        "update",
        "reset",
        "profiles.create",
        "profiles.select",
        "profiles.delete",
    ):
        runtime.register_command_handler(
            "preferences." + name,
            api.plugin_preferences_change,
            summary="Persist revision-checked plugin settings for future operations.",
            payload_fields=(
                *_scope(),
                field("expected_revision", required=True, field_type="string|null"),
                field("schema_revision", field_type="string"),
                field("application_revision", field_type="string"),
                field("values", field_type="object"),
                field("keys", field_type="array|null"),
            ),
            tags=("preferences", "plugins", "write"),
            remote_capabilities=("admin",),
            recovery="desired_state",
        )
