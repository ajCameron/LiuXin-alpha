"""Exercise the shared management service through Core and operational surfaces."""

import json
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.providers.guarded import GuardedProvider

from LiuXin_alpha.core import CoreHttpDaemon, RemoteCoreClient
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.plugins.management.models import PluginManagementError
from LiuXin_alpha.surfaces.cli.app import main
from tests.core.test_providers import provider


def runtime(manager, *providers):
    return create_core(
        library=SimpleNamespace(database=object()),
        preferences={},
        plugin_manager=manager,
        providers=providers,
    )


def exercise(client):
    rows = client.query("plugins.list")["plugins"]
    assert any(item["id"] == "provider:example" for item in rows)
    payload = {
        "id": "source:books",
        "plugin": "example",
        "options": {"root": "/books"},
        "expected_revision": None,
    }
    assert client.query("plugins.configuration.validate", payload) == {"valid": True}
    created = client.command("plugins.configure", payload, command_id="create-books")
    assert created["state"] == "succeeded"
    assert (
        client.query("plugins.configuration.get", {"id": "source:books"})["revision"]
        == created["revision"]
    )
    client.command(
        "plugins.disable", {"id": "source:books"}, command_id="disable-books"
    )
    assert client.query("plugins.describe", {"id": "source:books"})["enabled"] is False
    assert (
        client.query("commands.outcome", {"command_id": "create-books"})["result"]
        == created
    )
    assert client.command("plugins.configure", payload, command_id="create-books")[
        "replayed"
    ]


def test_core_requires_no_catalogue_access(manager):
    with runtime(manager) as core:
        exercise(core)
        routes = {item["name"]: item for item in core.describe_endpoint_capabilities()}
        for name in (
            "plugins.list",
            "plugins.describe",
            "plugins.enable",
            "plugins.disable",
            "plugins.configure",
        ):
            assert routes[name]["remote_capabilities"] == ["admin"]
        assert routes["plugins.configure"]["recovery"] == "desired_state"


def test_core_disable_blocks_borrowed_instance_new_reads(manager):
    with runtime(manager, provider()) as core:
        assert core.query("providers.enumerate", {"provider_id": "local-books"})[
            "items"
        ]
        core.command("plugins.disable", {"id": "source:local-books"})
        with pytest.raises(CoreError) as error:
            core.query("providers.enumerate", {"provider_id": "local-books"})
        assert error.value.code == "plugin_disabled"
        assert (
            core.query("providers.describe", {"provider_id": "local-books"})[
                "provider_id"
            ]
            == "local-books"
        )
        core.command("plugins.enable", {"id": "source:local-books"})
        assert core.query("providers.enumerate", {"provider_id": "local-books"})[
            "items"
        ]


def test_guarded_instance_rechecks_policy_without_reopening(manager):
    source = provider()
    manager.observe_providers((source.description,))
    wrapped = GuardedProvider(
        source, lambda: manager.admit_provider(source.description)
    )
    assert wrapped.enumerate_records().items
    manager.change("disable", {"id": "source:local-books"}, "disable")
    with pytest.raises(PluginManagementError):
        wrapped.enumerate_records()
    assert wrapped.description is source.description


def test_http_parity_and_admin_authority(manager):
    with runtime(manager) as core:
        daemon = CoreHttpDaemon(
            core, policy=CoreTransportPolicy.trusted("management-test")
        )
        try:
            daemon.start()
            host, port = daemon.server_address
            endpoint = f"http://{host}:{port}"
            exercise(
                RemoteCoreClient(endpoint=endpoint, bearer_token="management-test")
            )
            anonymous = RemoteCoreClient(endpoint=endpoint)
            with pytest.raises(RemoteProxyError):
                anonymous.query("plugins.list")
        finally:
            daemon.stop()


def test_cli_offline_and_configuration_file(manager, monkeypatch, capsys, tmp_path):
    from LiuXin_alpha.configuration import ConfigurationPaths

    monkeypatch.setattr(
        ConfigurationPaths,
        "resolve",
        lambda **kw: SimpleNamespace(components=manager.directory),
    )
    monkeypatch.setattr(
        "LiuXin_alpha.surfaces.cli.plugins.open_cli_core",
        lambda *a, **k: pytest.fail("opened catalogue"),
    )
    monkeypatch.setattr(
        "LiuXin_alpha.core.settings.selected_manifest_path", lambda **kw: (None, "test")
    )
    assert main(["plugins", "list", "--json"]) == 0
    assert any(
        row["id"] == "provider:example"
        for row in json.loads(capsys.readouterr().out)["plugins"]
    )
    configuration = tmp_path / "configuration.json"
    configuration.write_text(
        json.dumps(
            {
                "plugin": "example",
                "options": {"root": "/books"},
                "expected_revision": None,
            }
        )
    )
    args = [
        "plugins",
        "configure",
        "source:books",
        "--configuration-file",
        str(configuration),
        "--command-id",
        "cli-create",
        "--json",
    ]
    assert main(args) == 0
    created = json.loads(capsys.readouterr().out)
    assert created["command_id"] == "cli-create"
    assert main(args) == 0
    assert json.loads(capsys.readouterr().out)["replayed"]


def test_cli_human_list(manager, monkeypatch, capsys):
    from LiuXin_alpha.configuration import ConfigurationPaths

    monkeypatch.setattr(
        ConfigurationPaths,
        "resolve",
        lambda **kw: SimpleNamespace(components=manager.directory),
    )
    monkeypatch.setattr(
        "LiuXin_alpha.core.settings.selected_manifest_path", lambda **kw: (None, "test")
    )
    assert main(["plugins", "list"]) == 0
    text = capsys.readouterr().out
    assert "IDENTITY | ENABLED" in text and "provider:example" in text
