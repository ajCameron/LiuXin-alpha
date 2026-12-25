"""Plugin administration using one service locally and named Core routes remotely."""

import argparse
import json
from uuid import uuid4

from LiuXin_alpha.surfaces.cli.common import (
    add_connection_arguments,
    add_json_output,
    emit_bytes,
    emit_json,
    load_json_object,
    open_cli_core,
)


def cmd_plugins(args: argparse.Namespace) -> int:
    """Inspect or edit the selected component scope without opening a local catalogue."""
    from LiuXin_alpha.configuration import ConfigurationPaths
    from LiuXin_alpha.core.settings import apply_system_profile, selected_manifest_path
    from LiuXin_alpha.core.wire import to_wire
    from LiuXin_alpha.plugins.management.service import PluginManager

    if (
        args.database
        or args.core_endpoint
        or selected_manifest_path(
            system_root=args.system_root, profile=args.profile, use_environment=True
        )[0]
        is not None
    ):
        apply_system_profile(args)
    operation = args.plugin_operation
    payload = {} if args.id is None else {"id": args.id}
    if operation == "list":
        payload.update(
            {
                key: getattr(args, key)
                for key in ("family", "capability", "scope")
                if getattr(args, key, None) is not None
            }
        )
    if args.configuration_file:
        values = load_json_object(args.configuration_file)
        if "id" in values and values["id"] != args.id:
            raise ValueError("Configuration file names a different plugin identity")
        payload.update(values)
    if args.expected_revision is not None:
        payload["expected_revision"] = args.expected_revision
    if operation.startswith("packages."):
        payload.update(
            {
                key: getattr(args, key)
                for key in (
                    "wheel",
                    "package",
                    "remove",
                    "offline",
                    "wheelhouse",
                    "plan_id",
                    "generation_id",
                )
                if getattr(args, key, None) is not None
            }
        )
    command_id = args.command_id or str(uuid4())
    write = operation in (
        "enable",
        "disable",
        "configure",
        "packages.plan",
        "packages.apply",
        "packages.activate",
        "packages.rollback",
    )
    if getattr(args, "core_endpoint", None):
        with open_cli_core(args, enable_storage_manager=False) as core:
            result = (
                core.command("plugins." + operation, payload, command_id=command_id)
                if write
                else core.query("plugins." + operation, payload)
            )
    else:
        paths = (
            getattr(args, "configuration_paths", None) or ConfigurationPaths.resolve()
        )
        if operation.startswith("packages."):
            # Recovery must remain available when a selected generation cannot
            # bootstrap, for example after an external base-environment upgrade.
            from LiuXin_alpha.plugins.packages.service import PackageService

            service = PackageService(paths.components)
            action = operation.removeprefix("packages.")
            if write:
                result = service.change(action, payload, command_id)
            elif action == "status":
                result = service.status()
            else:
                result = service.plan(payload["plan_id"])
        else:
            manager = PluginManager(paths.components)
            try:
                if write:
                    result = manager.change(operation, payload, command_id)
                elif operation == "list":
                    result = {"plugins": manager.list(**payload)}
                elif operation == "describe":
                    result = manager.describe(payload["id"])
                elif operation == "configuration.get":
                    result = manager.configuration(payload["id"])
                else:
                    validated = manager.validate(
                        payload["id"],
                        plugin=payload.get("plugin"),
                        options=payload.get("options"),
                        customization=payload.get("customization"),
                    )
                    result = {"valid": validated["valid"]}
            finally:
                manager.close()
    value = to_wire(result)
    if args.json or args.compact or args.output != "-":
        emit_json(value, args)
    else:
        if operation == "list":
            lines = ["IDENTITY | ENABLED | RUNTIME | SCOPE"]
            for item in value["plugins"]:
                enabled = (
                    "unknown"
                    if item["enabled"] is None
                    else "yes"
                    if item["enabled"]
                    else "no"
                )
                lines.append(
                    f"{item['id']} | {enabled} | {item['runtime_state']} | {item['scope']}"
                    + (f" ({item['reason']})" if item["reason"] else "")
                )
            output = "\n".join(lines)
        else:
            output = json.dumps(value, indent=2, ensure_ascii=False)
        emit_bytes((output + "\n").encode())
    return 0


def add_management_commands(
    commands: argparse._SubParsersAction[argparse.ArgumentParser],
) -> None:
    """Add explicit commands, JSON-file configuration and replay identities."""
    packages = commands.add_parser(
        "packages", help="Install, upgrade and roll back native wheel packages."
    )
    actions = packages.add_subparsers(dest="package_action", required=True)
    for operation in ("status", "plan", "show-plan", "apply", "activate", "rollback"):
        child = actions.add_parser(operation)
        add_connection_arguments(child)
        add_json_output(child)
        child.add_argument("--json", action="store_true")
        child.add_argument(
            "--command-id", help="Reuse an ID to recover a previous mutation."
        )
        child.set_defaults(
            handler=cmd_plugins,
            plugin_operation="packages."
            + ("plan.get" if operation == "show-plan" else operation),
            id=None,
            configuration_file=None,
            expected_revision=None,
        )
        if operation == "plan":
            sources = child.add_mutually_exclusive_group(required=True)
            sources.add_argument("--wheel", help="Local wheel path on the Core host.")
            sources.add_argument(
                "--package",
                help="Exact PyPI name==version; replaces that managed root when upgrading.",
            )
            sources.add_argument(
                "--remove", help="Remove a managed root in the next generation."
            )
            child.add_argument("--offline", action="store_true")
            child.add_argument(
                "--wheelhouse",
                help="Local directory containing dependency wheels on the Core host.",
            )
        if operation in ("show-plan", "apply"):
            child.add_argument("plan_id")
        if operation in ("activate", "rollback"):
            child.add_argument("generation_id")
        if operation in ("apply", "activate", "rollback"):
            child.add_argument("--expected-revision", type=int, required=True)
    for name in ("list", "describe", "enable", "disable", "configure", "configuration"):
        parser = commands.add_parser(name, help="Manage plugin " + name + ".")
        children = [(parser, name)]
        if name == "configuration":
            nested = parser.add_subparsers(dest="configuration_command", required=True)
            children = [
                (nested.add_parser(action), "configuration." + action)
                for action in ("get", "validate")
            ]
        for child, operation in children:
            if name != "list":
                child.add_argument(
                    "id", help="Exact identity from plugins list, such as source:books."
                )
            else:
                child.set_defaults(id=None)
                for filter_name in ("family", "capability", "scope"):
                    child.add_argument(
                        "--" + filter_name, help="Filter plugin " + filter_name + "."
                    )
            add_connection_arguments(child)
            add_json_output(child)
            child.add_argument(
                "--json", action="store_true", help="Emit structured JSON."
            )
            child.add_argument(
                "--command-id", help="Reuse an ID to recover a previous mutation."
            )
            child.add_argument(
                "--expected-revision",
                type=int,
                help="Expected policy revision for enable/disable.",
            )
            child.add_argument(
                "--configuration-file",
                required=operation in ("configure", "configuration.validate"),
                help="JSON object with options/plugin and expected_revision (null when creating).",
            )
            child.set_defaults(handler=cmd_plugins, plugin_operation=operation)
