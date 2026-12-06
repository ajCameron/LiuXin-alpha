"""Bind declarative command extensions to argparse; import only at dispatch."""

from __future__ import annotations

import argparse
import json
import re
import sys
from collections import Counter
from copy import deepcopy
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from LiuXin_alpha.configuration import ConfigurationPaths
    from LiuXin_alpha.core.settings import ResolvedSystemProfile

from liuxin_alpha_plugins.registry import PluginRegistry, RegistrySnapshot
from liuxin_alpha_plugins.registry.extensions import (
    ExtensionPoint,
    bind_extensions,
    discover_extensions,
)

CONTRACT = "liuxin.cli.command.v1"
ROOT_POINT = ExtensionPoint("liuxin.cli.commands", CONTRACT)
_TOKEN = re.compile(r"[a-z][a-z0-9]*(?:-[a-z0-9]+)*\Z")
_RESERVED = {
    "handler",
    "surface",
    "system_root",
    "profile",
    "global_system_root",
    "global_profile",
    "configuration_paths",
    "resolved_system_manifest",
}
_TYPES = {"string": str, "integer": int, "number": float, "boolean": bool}
_CONNECTION_OPTIONS = {
    "--database",
    "--core-endpoint",
    "--core-token-file",
    "--core-timeout",
    "--job-ledger",
    "--db-type",
}


def _help_text(value: object) -> str:
    if not isinstance(value, str) or any(
        ord(char) < 32 and char not in "\n\t" for char in value
    ):
        raise ValueError("Help must be text without control characters")
    value.encode("utf-8")
    return value


def _arguments(data: dict) -> list[tuple[list[str], dict]]:
    arguments = data.get("arguments", [])
    if not isinstance(arguments, list) or len(arguments) > 64:
        raise ValueError("Expected at most 64 command arguments")
    result = []
    seen = {"--help", "-h", "--system-root", "--profile"}
    destinations = set(_RESERVED)
    if "context" in data:
        seen.update(_CONNECTION_OPTIONS)
        destinations.update(
            option[2:].replace("-", "_") for option in _CONNECTION_OPTIONS
        )
        destinations.add("database_metadata")
    for argument in arguments:
        if not isinstance(argument, dict) or set(argument) - {
            "names",
            "type",
            "help",
            "default",
            "choices",
            "required",
        }:
            raise ValueError("Invalid command argument fields")
        names = argument.get("names")
        if (
            not isinstance(names, list)
            or not names
            or not all(isinstance(name, str) for name in names)
        ):
            raise ValueError("Argument names must be a nonempty string list")
        positional = not names[0].startswith("-")
        if positional:
            if len(names) != 1 or not _TOKEN.fullmatch(names[0]):
                raise ValueError("Invalid positional argument name")
        elif not re.fullmatch(r"--[a-z][a-z0-9]*(?:-[a-z0-9]+)*", names[0]) or any(
            not re.fullmatch(r"--[a-z][a-z0-9]*(?:-[a-z0-9]+)*|-[a-zA-Z]", name)
            for name in names
        ):
            raise ValueError("Options need a long name and optional flag aliases")
        destination = names[0].lstrip("-").replace("-", "_")
        if (
            len(set(names)) != len(names)
            or seen.intersection(names)
            or destination in destinations
        ):
            raise ValueError("Duplicate or reserved command argument")
        seen.update(names)
        destinations.add(destination)
        kind = argument.get("type", "string")
        if not isinstance(kind, str) or kind not in _TYPES:
            raise ValueError("Unsupported argument type")
        help_text = _help_text(argument.get("help", ""))
        options: dict[str, Any] = (
            {"help": help_text.replace("%", "%%"), "dest": destination}
            if not positional
            else {"help": help_text.replace("%", "%%")}
        )
        if kind == "boolean":
            if positional or any(key in argument for key in ("choices", "required")):
                raise ValueError("Boolean arguments are optional flags")
            if argument.get("default", False) is not False:
                raise ValueError("Boolean flags default to false")
            options["action"] = "store_true"
        else:
            expected = _TYPES[kind]
            options["type"] = expected

            def valid(value, expected=expected, kind=kind):
                return (
                    type(value) is expected or kind == "number" and type(value) is int
                )

            if "choices" in argument:
                choices = argument["choices"]
                if (
                    not isinstance(choices, list)
                    or not choices
                    or not all(valid(value) for value in choices)
                ):
                    raise ValueError("Choices must match the argument type")
                options["choices"] = choices
            if "default" in argument:
                default = argument["default"]
                if (
                    positional
                    or not valid(default)
                    or "choices" in options
                    and default not in options["choices"]
                ):
                    raise ValueError("Invalid argument default")
                options["default"] = default
            if "required" in argument:
                if positional or type(argument["required"]) is not bool:
                    raise ValueError("required applies to value options only")
                options["required"] = argument["required"]
        # Positional dest must also normalize hyphens for a predictable Namespace.
        result.append(([destination] if positional else names, options))
    return result


def _validate(spec: dict, identity: str) -> None:
    if spec["contract"] != CONTRACT:
        raise ValueError("Unsupported CLI command contract")
    data = spec["data"]
    if set(data) - {"kind", "name", "help", "arguments", "context", "preferences"}:
        raise ValueError("Unknown CLI command fields")
    if "context" in data or "preferences" in data:
        from liuxin_alpha_plugins.preferences.extensions import extension_declaration

        extension_declaration(identity, spec)
    name = data.get("name")
    if not isinstance(name, str) or not _TOKEN.fullmatch(name):
        raise ValueError("Invalid CLI command name")
    _help_text(data.get("help", ""))
    points = spec.get("provides", [])
    if data.get("kind") == "group":
        if (
            len(points) != 1
            or points[0]["contract"] != CONTRACT
            or spec.get("implementation") is not None
            or data.get("arguments", []) != []
        ):
            raise ValueError(
                "A CLI group exposes exactly one command point and has no handler or arguments"
            )
    elif data.get("kind") == "command":
        if points or not spec.get("implementation"):
            raise ValueError(
                "A CLI command needs a handler and cannot expose child points"
            )
        _arguments(data)
    else:
        raise ValueError("CLI declaration kind must be group or command")


class CliExtensions:
    """A captured grammar and component policy; no plugin code runs at assembly."""

    def __init__(
        self,
        snapshot: RegistrySnapshot,
        components: Path | None = None,
        *,
        configuration_paths: ConfigurationPaths | None = None,
        system_profile: ResolvedSystemProfile | None = None,
    ):
        from LiuXin_alpha.configuration import ConfigurationPaths

        self.snapshot = snapshot
        self.components = components
        self.configuration_paths = configuration_paths or ConfigurationPaths.resolve(
            config_dir=components
        )
        if (
            components is not None
            and Path(components).resolve()
            != self.configuration_paths.components.resolve()
        ):
            raise ValueError(
                "CLI policy and context paths must use the same component scope"
            )
        self.system_profile = deepcopy(system_profile)
        self.diagnostics: tuple[tuple[str, str], ...] = ()

    def register(self, subparsers: argparse._SubParsersAction) -> None:
        rows = []
        specs = {}
        errors = {}
        for row in self.snapshot.registrations:
            if row.description.family != "extension":
                continue
            if row.descriptor_json is None:
                rows.append(row)
                continue
            spec = json.loads(row.descriptor_json)
            # A different surface's contract is not this host's responsibility.
            if (
                not spec["contract"].startswith("liuxin.cli.command.")
                and spec["point"] != ROOT_POINT.id
            ):
                continue
            identity = row.description.id
            specs[identity] = spec
            try:
                _validate(spec, identity)
                if (
                    spec["point"] == ROOT_POINT.id
                    and spec["data"]["name"] in subparsers.choices
                ):
                    raise ValueError("Command name is reserved by the CLI")
            except (ValueError, TypeError) as error:
                errors[identity] = str(error)
            rows.append(row)
        names = Counter(
            (spec["point"], spec["data"].get("name"))
            for identity, spec in specs.items()
            if identity not in errors
        )
        for identity, spec in specs.items():
            if (
                identity not in errors
                and names[spec["point"], spec["data"]["name"]] > 1
            ):
                errors[identity] = "Duplicate command name at extension point"
        rows = tuple(
            replace(
                row,
                description=replace(
                    row.description, available=False, reason=errors[row.description.id]
                ),
            )
            if row.description.id in errors
            else row
            for row in rows
        )
        bindings = bind_extensions(
            RegistrySnapshot(self.snapshot.generation, rows), (ROOT_POINT,)
        )
        self.diagnostics = tuple(
            (binding.registration.description.id, binding.reason)
            for binding in bindings
            if binding.reason
        )
        by_id = {binding.registration.description.id: binding for binding in bindings}
        points = {ROOT_POINT.id: subparsers}
        for binding in bindings:
            if binding.reason:
                continue
            row = binding.registration
            spec = specs[row.description.id]
            data = spec["data"]
            parser = points[spec["point"]].add_parser(
                data["name"],
                help=data.get("help", "").replace("%", "%%"),
                description=data.get("help", ""),
                allow_abbrev=False,
            )
            if data["kind"] == "group":
                points[spec["provides"][0]["id"]] = parser.add_subparsers(required=True)
            else:
                if "context" in data:
                    from .common import add_connection_arguments

                    add_connection_arguments(parser)
                for names, options in _arguments(data):
                    parser.add_argument(*names, **options)
                chain = [row.description.id]
                parent = binding.owner_id
                while parent is not None:
                    chain.append(parent)
                    parent = by_id[parent].owner_id
                parser.set_defaults(handler=self._handler(row, tuple(chain)))

    def _handler(self, row, chain):
        uses_context = "context" in json.loads(row.descriptor_json)["data"]
        components = self.components
        if uses_context and components is None:
            components = self.configuration_paths.components

        def run(args):
            if components is not None:
                from LiuXin_alpha.plugins.management.policy import PluginPolicy

                states = PluginPolicy(
                    components / "plugins" / "management.sqlite"
                ).states()
                if any(
                    states.get(identity, (True, 0))[0] is False for identity in chain
                ):
                    raise ValueError(
                        "CLI extension or its owning group has been disabled"
                    )
            implementation = row.implementation
            if implementation is None:
                raise ValueError("CLI extension has no implementation")

            def invoke(*arguments):
                handler = implementation.load()
                if not callable(handler):
                    raise TypeError("CLI extension implementation must be callable")
                return handler(*arguments)

            if uses_context:
                from .context import command_context

                with command_context(
                    row,
                    self.snapshot,
                    args,
                    self.configuration_paths,
                    self.system_profile,
                ) as context:
                    return invoke(args, context)
            return invoke(args)

        return run


def _capture_environment(*, system_root=None, profile=None):
    """Select client-local declarations/policy using the same paths as Core."""
    from LiuXin_alpha.configuration import ConfigurationPaths
    from LiuXin_alpha.core.settings import load_system_profile
    from LiuXin_alpha.plugins.management.policy import PluginPolicy
    from LiuXin_alpha.plugins.packages.runtime import bootstrap

    selected = load_system_profile(
        system_root=system_root, profile=profile, required=False
    )
    paths = (
        ConfigurationPaths.resolve()
        if selected is None
        else ConfigurationPaths.resolve(
            system_root=selected.system_root,
            preferences_dir=selected.values.get("preferences_directory"),
            config_dir=selected.values.get("config_directory"),
        )
    )
    bootstrap(paths.components)
    states = PluginPolicy(paths.components / "plugins" / "management.sqlite").states()
    snapshot = PluginRegistry((discover_extensions,)).refresh()
    rows = tuple(
        replace(
            row,
            description=replace(
                row.description, enabled=states.get(row.description.id, (True, 0))[0]
            ),
        )
        if row.description.family == "extension"
        else row
        for row in snapshot.registrations
    )
    return RegistrySnapshot(snapshot.generation, rows), paths, selected


def capture_declarations(
    *, system_root=None, profile=None
) -> tuple[RegistrySnapshot, Path]:
    """Capture passive declarations for content hosts without opening services."""
    snapshot, paths, _ = _capture_environment(system_root=system_root, profile=profile)
    return snapshot, paths.components


def capture_extensions(*, system_root=None, profile=None) -> CliExtensions:
    """Capture the package declarations for the CLI command contract."""
    snapshot, paths, selected = _capture_environment(
        system_root=system_root, profile=profile
    )
    return CliExtensions(
        snapshot, paths.components, configuration_paths=paths, system_profile=selected
    )


def extend_parser(parser: argparse.ArgumentParser, argv: list[str]) -> None:
    """Discover for plugin commands/help/completion; keep built-in recovery independent."""
    selectors = argparse.ArgumentParser(
        prog=parser.prog, add_help=False, allow_abbrev=False
    )
    selectors.add_argument("--system-root")
    selectors.add_argument("--profile")
    args, remaining = selectors.parse_known_args(argv)
    subparsers = next(
        action
        for action in parser._actions
        if isinstance(action, argparse._SubParsersAction)
    )
    command = remaining[0] if remaining else ""
    if (
        command in subparsers.choices
        and command != "completion"
        or command.startswith("-")
        and command not in ("--help", "-h")
        or not command
    ):
        return
    if args.system_root and args.profile:
        parser.error("--system-root and --profile are mutually exclusive")
    try:
        extensions = capture_extensions(
            system_root=args.system_root, profile=args.profile
        )
        extensions.register(subparsers)
    except Exception as error:
        print(f"CLI extensions unavailable: {error}", file=sys.stderr)
        return
    parser.set_defaults(_cli_extensions=extensions)
    for identity, reason in extensions.diagnostics:
        print(f"CLI extension {identity}: {reason}", file=sys.stderr)
