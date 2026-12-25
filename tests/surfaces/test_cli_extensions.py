"""Declarative CLI composition, lazy dispatch, diagnostics and scoped admission."""

import json
import sys
from dataclasses import replace

import pytest
from LiuXin_alpha_plugins.registry import PluginRegistry, RegistrySnapshot

from LiuXin_alpha.surfaces.cli import app, completion, extensions, parsers
from tests.plugins.test_extensions import capture, install_manifest


def command(name="recommend", *, point="reading.commands"):
    return {
        "id": name,
        "point": point,
        "contract": extensions.CONTRACT,
        "data": {
            "kind": "command",
            "name": name,
            "help": "100% readable %(missing)s",
            "arguments": [
                {"names": ["topic"]},
                {"names": ["--limit", "-n"], "type": "integer", "default": 2},
                {"names": ["--verbose"], "type": "boolean"},
            ],
        },
        "implementation": "liuxin_test_cli_extension:run",
    }


def group():
    return {
        "id": "reading",
        "point": extensions.ROOT_POINT.id,
        "contract": extensions.CONTRACT,
        "data": {"kind": "group", "name": "reading", "help": "Reading tools"},
        "provides": [{"id": "reading.commands", "contract": extensions.CONTRACT}],
    }


def parser_for(snapshot, components=None):
    catalog = extensions.CliExtensions(snapshot, components)
    return parsers.create_parser(
        register_completion=completion.build_completion_parser, extensions=catalog
    ), catalog


@pytest.fixture
def fleet(tmp_path, monkeypatch):
    install_manifest(
        tmp_path,
        monkeypatch,
        [group(), command(), command("suggest", point=extensions.ROOT_POINT.id)],
    )
    marker = tmp_path / "imported"
    (tmp_path / "liuxin_test_cli_extension.py").write_text(
        f"from pathlib import Path\nPath({str(marker)!r}).write_text('loaded')\n"
        "def run(args):\n    print(f'{args.topic}:{args.limit}:{args.verbose}')\n    return 7\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.delitem(sys.modules, "liuxin_test_cli_extension", raising=False)
    yield capture(), marker
    sys.modules.pop("liuxin_test_cli_extension", None)


def test_help_completion_and_dispatch_use_one_passive_snapshot(fleet, capsys):
    snapshot, marker = fleet
    parser, catalog = parser_for(snapshot)
    assert catalog.diagnostics == ()
    assert not marker.exists()
    for argv in (["--help"], ["reading", "--help"], ["reading", "recommend", "--help"]):
        with pytest.raises(SystemExit) as result:
            parser.parse_args(argv)
        assert result.value.code == 0
    assert "100% readable %(missing)s" in capsys.readouterr().out
    tree = completion._command_tree(parser)
    assert "recommend" in tree["reading",]
    assert "--limit" in tree["reading", "recommend"]
    for shell in ("bash", "zsh", "fish"):
        args = parser.parse_args(["completion", shell])
        assert args.handler(args) == 0
        assert "reading" in capsys.readouterr().out
    assert not marker.exists()
    args = parser.parse_args(
        ["reading", "recommend", "fiction", "-n", "3", "--verbose"]
    )
    assert not marker.exists()
    assert args.handler(args) == 7
    assert capsys.readouterr().out == "fiction:3:True\n"
    assert marker.read_text() == "loaded"


def test_main_selects_profile_before_plugin_dispatch(fleet, monkeypatch, capsys):
    snapshot, marker = fleet
    selected = []

    def capture(**kwargs):
        selected.append(kwargs)
        return extensions.CliExtensions(snapshot)

    monkeypatch.setattr(extensions, "capture_extensions", capture)
    assert app.main(["suggest", "fiction", "--profile", "home"]) == 7
    assert selected == [{"system_root": None, "profile": "home"}]
    assert capsys.readouterr().out == "fiction:2:False\n"
    assert marker.exists()


def test_bare_invocation_prints_getting_started_help(capsys):
    assert app.main([]) == 0
    output = capsys.readouterr().out
    assert "Getting started:" in output
    assert "liuxin init --wizard" in output
    assert "liuxin terminal" in output
    assert "liuxin manual" in output
    assert "liuxin status" in output
    assert "liuxin COMMAND --help" in output


def test_terminal_command_forwards_options_and_global_profile(monkeypatch):
    from LiuXin_alpha.surfaces.terminal import app as terminal_app

    calls = []
    monkeypatch.setattr(terminal_app, "main", lambda argv: calls.append(argv) or 7)

    assert app.main(["terminal", "--profile", "home", "--ui-mode", "plain"]) == 7
    assert calls == [["--profile", "home", "--ui-mode", "plain"]]
    assert app.main(["terminal", "--help"]) == 7
    assert calls[-1] == ["--help"]


@pytest.mark.parametrize(
    "edit",
    [
        {"data": {"kind": "command", "name": "unsafe;echo"}},
        {
            "data": {"kind": "command", "name": "catalog"},
            "point": extensions.ROOT_POINT.id,
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [{"names": ["--handler"]}],
            }
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [{"names": ["--profile"]}],
            }
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [{"names": ["--value", "-h"]}],
            }
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [{"names": ["--value"]}, {"names": ["--value"]}],
            }
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [{"names": ["--value"], "type": "eval"}],
            }
        },
        {
            "data": {
                "kind": "command",
                "name": "bad",
                "arguments": [
                    {"names": ["--count"], "type": "integer", "default": "many"}
                ],
            }
        },
        {"contract": "liuxin.cli.command.v2", "point": extensions.ROOT_POINT.id},
    ],
)
def test_bad_contribution_cannot_break_builtin_or_unrelated_commands(
    tmp_path, monkeypatch, edit
):
    install_manifest(
        tmp_path,
        monkeypatch,
        [
            group(),
            {**command(), **edit},
            command("working", point=extensions.ROOT_POINT.id),
        ],
    )
    parser, catalog = parser_for(capture())
    assert catalog.diagnostics
    assert parser.parse_args(["plugins", "list"]).plugin_operation == "list"
    assert parser.parse_args(["working", "topic"]).topic == "topic"


def test_colliding_groups_and_descendants_are_all_excluded(tmp_path, monkeypatch):
    another = {
        **group(),
        "id": "other",
        "provides": [{"id": "other.commands", "contract": extensions.CONTRACT}],
    }
    install_manifest(tmp_path, monkeypatch, [group(), another, command()])
    parser, catalog = parser_for(capture())
    assert len(catalog.diagnostics) == 3
    assert "reading" not in completion._command_tree(parser)[()]


def test_policy_is_rechecked_before_import_including_owner(fleet, tmp_path):
    from LiuXin_alpha.plugins.management.service import PluginManager

    snapshot, marker = fleet
    components = tmp_path / "components"
    parser, _ = parser_for(snapshot, components)
    args = parser.parse_args(["reading", "recommend", "fiction"])
    manager = PluginManager(
        components, registry=PluginRegistry((lambda: snapshot.registrations,))
    )
    try:
        owner = next(
            row.id for row in manager.list(family="extension") if row.name == "reading"
        )
        manager.change("disable", {"id": owner}, "disable-reading")
        with pytest.raises(ValueError, match="disabled"):
            args.handler(args)
        assert not marker.exists()
        disabled = RegistrySnapshot(
            registrations=tuple(
                replace(row, description=replace(row.description, enabled=False))
                if row.description.id == owner
                else row
                for row in snapshot.registrations
            )
        )
        new_parser, catalog = parser_for(disabled, components)
        assert len(catalog.diagnostics) == 2
        assert "reading" not in completion._command_tree(new_parser)[()]
        manager.change("enable", {"id": owner}, "enable-reading")
        assert args.handler(args) == 7
    finally:
        manager.close()


def test_builtins_do_not_discover_extensions_and_recovery_survives(
    monkeypatch, tmp_path, capsys
):
    monkeypatch.setenv("LIUXIN_CONFIG_DIR", str(tmp_path / "components"))
    monkeypatch.setattr(
        extensions,
        "capture_extensions",
        lambda **kw: pytest.fail("discovery during builtin dispatch"),
    )
    assert app.main(["plugins", "packages", "status", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["selected"] is None


def test_extension_capture_uses_profile_component_paths(tmp_path, monkeypatch):
    from LiuXin_alpha.core.settings import SYSTEM_MANIFEST_FORMAT
    from LiuXin_alpha.plugins.packages import runtime

    components = tmp_path / "profile-components"
    manifest = tmp_path / "profile.json"
    manifest.write_text(
        json.dumps(
            {
                "version": 1,
                "format": SYSTEM_MANIFEST_FORMAT,
                "database": "catalog.sqlite",
                "config_directory": str(components),
            }
        )
    )
    selected = []
    monkeypatch.setattr(runtime, "bootstrap", lambda path: selected.append(path))
    monkeypatch.setattr(extensions, "discover_extensions", lambda: ())
    catalog = extensions.capture_extensions(profile=str(manifest))
    assert catalog.components == components
    assert selected == [components]
    assert not components.exists()
