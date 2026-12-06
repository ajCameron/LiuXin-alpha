"""One discovery snapshot across administration, packages and scoped hosts."""

import json
from importlib import metadata
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.registry import PluginRegistryError
from liuxin_alpha_plugins.registry.packages import provider_snapshot

from LiuXin_alpha.plugins.management.models import PluginManagementError
from tests.plugins.management.test_core_cli import runtime
from tests.plugins.management.test_management import configure


def test_configuration_uses_one_scan_and_captured_descriptor(
    manager, installed, monkeypatch
):
    calls = []

    def entries(*, group):
        calls.append(group)
        return installed.get(group, ())

    monkeypatch.setattr(metadata, "entry_points", entries)
    configure(manager)
    assert calls == [
        "liuxin.providers",
        "liuxin.provider_descriptors",
        "liuxin.extensions",
    ]
    calls.clear()
    result = manager.configuration("source:books")
    assert result["schema"]["name"] == "example"
    assert calls == [
        "liuxin.providers",
        "liuxin.provider_descriptors",
        "liuxin.extensions",
    ]
    snapshot = manager.registry.snapshot()
    installed.clear()
    from LiuXin_alpha.plugins.management.schema import descriptor

    assert descriptor("example", snapshot=snapshot)["fields"]
    assert manager.describe("provider:example").installed is False


def test_invalid_descriptor_is_visible_and_cannot_resolve(manager, installed):
    dist = installed["liuxin.providers"][0].dist
    dist.locate_file("example/descriptor.json").write_text("[]")
    item = manager.describe("provider:example")
    assert item.available is False and "Invalid" in item.reason
    with pytest.raises(PluginRegistryError):
        manager.registry.snapshot().resolve(item.id)
    with pytest.raises(PluginManagementError):
        configure(manager)


def test_host_resolves_exact_snapshot_without_second_discovery(installed, monkeypatch):
    from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

    from LiuXin_alpha.plugins.provider_host import load_provider_plugin

    expected = ProviderPlugin("example", lambda *_: None)
    installed["liuxin.providers"][0].load = lambda: expected
    snapshot = provider_snapshot()
    monkeypatch.setattr(metadata, "entry_points", lambda **kw: pytest.fail("rescanned"))
    assert load_provider_plugin("example", snapshot=snapshot) is expected


def test_scoped_formats_preserve_domain_selection_and_do_not_construct(manager):
    from LiuXin_alpha.file_formats.providers.conversion import OEBImporter
    from LiuXin_alpha.file_formats.providers.registry import ProviderRegistry

    class Reader(OEBImporter):
        provider_id = "example.reader"
        version = "1"
        licence = "GPL-3.0-only"
        oeb_source_formats = frozenset({"txt"})

        def __init__(self):
            pytest.fail("constructed provider")

        def import_oeb(self, source, source_format, context):
            pytest.fail("executed provider")

    formats = ProviderRegistry()
    formats.register(Reader)
    handle = manager.attach_format_registry(formats, scope="format-session:test")
    rows = manager.list(
        family="format", capability="OEBImporter", scope="format-session:test"
    )
    assert len(rows) == 1 and rows[0].name == Reader.provider_id
    assert formats.oeb_importers("txt") == (Reader,)
    assert rows[0].actions == ()
    handle.close()
    assert manager.list(family="format") == ()
    assert formats.oeb_importers("txt") == (Reader,)


def test_core_maintenance_and_borrowed_sources_detach_on_shutdown(manager):
    from tests.core.test_providers import provider

    core = runtime(manager, provider())
    core.shutdown()
    assert not manager.list(family="provider", scope="deployment") or all(
        row.id != "source:local-books" for row in manager.list()
    )
    from LiuXin_alpha.core.factory import create_core

    database = SimpleNamespace(
        uuid="library-one",
        driver=SimpleNamespace(
            _maintenance_runtime=SimpleNamespace(
                _declarations={
                    "audit": SimpleNamespace(name="audit", version="1", mode="query")
                },
                _installed={},
            )
        ),
    )
    with create_core(
        library=SimpleNamespace(database=database),
        preferences={},
        plugin_manager=manager,
    ) as core:
        rows = core.query("plugins.list", {"family": "maintenance"})["plugins"]
        assert len(rows) == 1 and rows[0]["scope"] == "library:library-one"
        assert core.query("plugins.describe", {"id": rows[0]["id"]}) == rows[0]
    assert manager.list(family="maintenance") == ()


def test_terminal_inventory_is_scoped_and_detaches_after_failed_startup(
    manager, tmp_path
):
    from io import StringIO

    from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
    from LiuXin_alpha.surfaces.terminal.plugins import TerminalLifecyclePluginAPI

    class Failing(TerminalLifecyclePluginAPI):
        name = "test-lifecycle"

        def on_startup(self, host):
            raise RuntimeError("startup failed")

    with runtime(manager) as core:
        browser = TextDatabaseBrowser(
            core,
            lifecycle_plugins=[Failing()],
            output=StringIO(),
            history_file=tmp_path / "history",
        )
        assert len(manager.list(family="terminal")) == 1
        with pytest.raises(RuntimeError, match="startup"):
            browser.startup()
        assert manager.list(family="terminal") == ()
        browser.shutdown(reason="failed")


def test_cli_filters_use_same_local_inventory(manager, monkeypatch, capsys):
    from LiuXin_alpha.configuration import ConfigurationPaths
    from LiuXin_alpha.surfaces.cli.app import main

    monkeypatch.setattr(
        ConfigurationPaths,
        "resolve",
        lambda **kw: SimpleNamespace(components=manager.directory),
    )
    monkeypatch.setattr(
        "LiuXin_alpha.core.settings.selected_manifest_path", lambda **kw: (None, "test")
    )
    assert (
        main(
            [
                "plugins",
                "list",
                "--family",
                "provider",
                "--scope",
                "deployment",
                "--json",
            ]
        )
        == 0
    )
    rows = json.loads(capsys.readouterr().out)["plugins"]
    assert [row["id"] for row in rows] == ["provider:example"]


def test_failed_core_startup_releases_borrowed_observations(manager, monkeypatch):
    from LiuXin_alpha.core.runtime import CoreRuntime
    from tests.core.test_providers import provider

    def fail(*args, **kwargs):
        raise RuntimeError("startup failed")

    monkeypatch.setattr(CoreRuntime, "_initialize_runtime", fail)
    with pytest.raises(RuntimeError, match="startup failed"):
        runtime(manager, provider())
    assert all(row.id != "source:local-books" for row in manager.list())


def test_registry_cannot_share_management_owners(manager, tmp_path):
    from LiuXin_alpha.plugins.management.service import PluginManager

    with pytest.raises(PluginRegistryError, match="owner"):
        PluginManager(tmp_path / "another", registry=manager.registry)
    manager.close()
    with pytest.raises(PluginManagementError, match="closed"):
        manager.list()
    second = PluginManager(tmp_path / "another", registry=manager.registry)
    assert second.describe("provider:example").enabled is True
    second.close()


def test_remote_terminal_uses_local_registry_without_remote_discovery(
    tmp_path, monkeypatch
):
    from io import StringIO

    from LiuXin_alpha.core import RemoteCoreClient
    from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
    from LiuXin_alpha.surfaces.terminal.plugins import TerminalLifecyclePluginAPI

    remote = RemoteCoreClient(endpoint="http://127.0.0.1:1")
    monkeypatch.setattr(
        remote, "query", lambda *a, **kw: pytest.fail("remote discovery")
    )
    browser = TextDatabaseBrowser(
        remote,
        lifecycle_plugins=[TerminalLifecyclePluginAPI()],
        output=StringIO(),
        history_file=tmp_path / "history",
    )
    rows = browser.plugin_registry.refresh().list(family="terminal")
    assert len(rows) == 1 and rows[0].scope == "session:" + browser.plugin_session_id
    browser.shutdown(reason="complete")
    assert browser.plugin_registry.refresh().list() == ()


def test_one_core_shutdown_does_not_remove_another_core_observation(manager):
    from tests.core.test_providers import provider

    first = runtime(manager, provider())
    second = runtime(manager, provider())
    try:
        first.shutdown()
        assert manager.describe("source:local-books").runtime_state == "registered"
    finally:
        first.shutdown()
        second.shutdown()
    assert all(row.id != "source:local-books" for row in manager.list())
