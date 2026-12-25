"""Declare administrative plugin routes without loading managed implementations."""

from LiuXin_alpha.core.program_endpoints.common import ProgramEndpointRegistrar, field
from LiuXin_alpha.core.program_endpoints.handlers import PluginHandlers


def install_queries(api: PluginHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """Register passive inventory and configuration inspection under admin authority."""
    identity = field("id", required=True, field_type="string")
    for name, fields in (
        ("packages.status", ()),
        ("packages.plan.get", (field("plan_id", required=True, field_type="string"),)),
        (
            "list",
            tuple(
                field(name, field_type="string")
                for name in ("family", "capability", "scope")
            ),
        ),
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
    for name, fields in (
        (
            "plan",
            tuple(
                field(key, field_type="boolean" if key == "offline" else "string")
                for key in ("wheel", "package", "remove", "offline", "wheelhouse")
            ),
        ),
        ("apply", (field("plan_id", required=True, field_type="string"),)),
        ("activate", (field("generation_id", required=True, field_type="string"),)),
        ("rollback", (field("generation_id", required=True, field_type="string"),)),
    ):
        runtime.register_command_handler(
            "plugins.packages." + name,
            api.plugins_change,
            summary="Plan, stage or select managed wheel generations; selection takes effect on restart.",
            payload_fields=fields
            + (
                ()
                if name == "plan"
                else (field("expected_revision", required=True, field_type="integer"),)
            ),
            tags=("plugins", "write"),
            remote_capabilities=("admin",),
            recovery="desired_state",
        )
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
