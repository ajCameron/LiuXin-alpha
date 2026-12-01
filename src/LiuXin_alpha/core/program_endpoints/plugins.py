"""Declare administrative plugin routes without loading managed implementations."""

from LiuXin_alpha.core.program_endpoints.common import ProgramEndpointRegistrar, field
from LiuXin_alpha.core.program_endpoints.handlers import PluginHandlers


def install_queries(api: PluginHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """Register passive inventory and configuration inspection under admin authority."""
    identity = field("id", required=True, field_type="string")
    for name, fields in (
        ("list", ()),
        ("describe", (identity,)),
        ("configuration.get", (identity,)),
        (
            "configuration.validate",
            (
                identity,
                field("plugin", field_type="string"),
                field("options", field_type="object"),
                field("customization", field_type="string"),
            ),
        ),
    ):
        runtime.register_query_handler(
            "plugins." + name,
            api.plugins_query,
            summary="Inspect passive plugin evidence or validate proposed configuration.",
            payload_fields=fields,
            tags=("plugins", "read"),
            remote_capabilities=("admin",),
        )


def install_commands(api: PluginHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """Register replayable desired-state edits, leaving admitted operations running."""
    for name in ("enable", "disable", "configure"):
        runtime.register_command_handler(
            "plugins." + name,
            api.plugins_change,
            summary="Persist desired plugin state with command identity and revision checks.",
            payload_fields=(
                field("id", required=True, field_type="string"),
                field(
                    "expected_revision",
                    required=name == "configure",
                    field_type="string|integer|null",
                ),
                field("plugin", field_type="string"),
                field("options", field_type="object"),
                field("customization", field_type="string"),
            ),
            tags=("plugins", "write"),
            remote_capabilities=("admin",),
            recovery="desired_state",
        )
