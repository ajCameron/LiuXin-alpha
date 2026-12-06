"""Package administration uses the same Core, CLI and outcome journal."""

import json
from types import SimpleNamespace

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.plugins.management.service import PluginManager
from LiuXin_alpha.surfaces.cli.app import main


def test_core_package_routes_and_outcomes(wheel, tmp_path):
    manager = PluginManager(tmp_path / "components")
    with create_core(
        library=SimpleNamespace(database=object()),
        preferences={},
        plugin_manager=manager,
    ) as core:
        assert core.query("plugins.packages.status")["revision"] == 0
        plan = core.command(
            "plugins.packages.plan",
            {"wheel": str(wheel()), "offline": True},
            command_id="plan",
        )
        assert (
            core.query("plugins.packages.plan.get", {"plan_id": plan["plan_id"]})[
                "plan_id"
            ]
            == plan["plan_id"]
        )
        staged = core.command(
            "plugins.packages.apply",
            {"plan_id": plan["plan_id"], "expected_revision": 0},
            command_id="apply",
        )
        assert (
            core.query("commands.outcome", {"command_id": "apply"})["result"] == staged
        )
        core.command(
            "plugins.packages.activate",
            {"generation_id": staged["generation_id"], "expected_revision": 1},
            command_id="activate",
        )
        assert core.query("plugins.packages.status")["restart_required"]
        assert not any(
            row["name"] == "managed-demo"
            for row in core.query("plugins.list")["plugins"]
        )
        routes = {item["name"]: item for item in core.describe_endpoint_capabilities()}
        for name in ("status", "plan.get", "plan", "apply", "activate", "rollback"):
            assert routes["plugins.packages." + name]["remote_capabilities"] == [
                "admin"
            ]


def test_cli_package_flow(wheel, tmp_path, monkeypatch, capsys):
    from LiuXin_alpha.configuration import ConfigurationPaths

    monkeypatch.setattr(
        ConfigurationPaths,
        "resolve",
        lambda **kw: SimpleNamespace(components=tmp_path / "components"),
    )
    monkeypatch.setattr(
        "LiuXin_alpha.core.settings.selected_manifest_path", lambda **kw: (None, "test")
    )
    assert (
        main(
            [
                "plugins",
                "packages",
                "plan",
                "--wheel",
                str(wheel()),
                "--offline",
                "--command-id",
                "cli-plan",
                "--json",
            ]
        )
        == 0
    )
    plan = json.loads(capsys.readouterr().out)
    assert (
        main(
            [
                "plugins",
                "packages",
                "apply",
                plan["plan_id"],
                "--expected-revision",
                "0",
                "--command-id",
                "cli-apply",
                "--json",
            ]
        )
        == 0
    )
    staged = json.loads(capsys.readouterr().out)
    assert (
        main(
            [
                "plugins",
                "packages",
                "activate",
                staged["generation_id"],
                "--expected-revision",
                "1",
                "--json",
            ]
        )
        == 0
    )
    assert "restart" in json.loads(capsys.readouterr().out)["effective"]
    assert main(["plugins", "packages", "status", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["selected"] == staged["generation_id"]
