"""Exercise real application plugins through the Core-owned preferences host."""

import json
from types import SimpleNamespace

import pytest
from liuxin_alpha_plugins.preferences import PreferenceError, PreferenceScope

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.file_formats import plugin_defaults, plugin_runtime
from LiuXin_alpha.plugins import application, configuration
from LiuXin_alpha.plugins.management.service import PluginManager


@pytest.fixture
def host(tmp_path, monkeypatch):
    settings = {
        "plugins": {},
        "plugin_customization": {},
        "disabled_plugins": set(),
        "enabled_plugins": set(),
    }
    for module in (application, configuration, plugin_defaults, plugin_runtime):
        monkeypatch.setattr(module, "config", settings)
    for name, value in (
        ("_initialized_plugins", None),
        ("_initializing", False),
        ("_preferences_factory", None),
        ("_host_open", False),
        ("_stopped", False),
    ):
        monkeypatch.setattr(application, name, value)
    monkeypatch.setattr(configuration, "configuration_directory", lambda: str(tmp_path))
    monkeypatch.setattr(application, "plugin_dir", str(tmp_path / "plugins"))
    previous = plugin_runtime._initialized_plugins
    plugin_runtime.reset_plugins()
    with create_core(
        library=SimpleNamespace(database=object()),
        preferences={},
        plugin_manager=PluginManager(tmp_path),
    ) as core:
        yield core
    plugin_runtime.reset_plugins()
    if previous is not None:
        plugin_runtime.bind_plugins(previous)


def test_real_source_adopts_legacy_settings_and_updates_through_core(
    host, tmp_path, monkeypatch
):
    from LiuXin_alpha.metadata.web_sources.amazon import Amazon

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Amazon])
    legacy = tmp_path / "metadata_sources" / "Amazon.com.json"
    legacy.parent.mkdir()
    legacy.write_text(json.dumps({"domain": "uk", "ignore_fields": ["tags"]}))
    original = legacy.read_bytes()
    scope = PreferenceScope("application:Amazon.com")
    with host.plugin_preferences.open_application_plugins() as plugins:
        (plugin,) = plugins
        assert plugin.settings.durable_writes
        assert plugin.prefs["domain"] == "uk"
        assert plugin.prefs["ignore_fields"] == ["tags"]
        plugin.prefs["domain"] = "fr"
        assert (
            host.query("preferences.describe", scope.payload())["values"]["domain"]
            == "fr"
        )
        with pytest.raises(RuntimeError, match="already open"):
            with host.plugin_preferences.open_application_plugins():
                pytest.fail("competing process host opened")
    assert legacy.read_bytes() == original
    assert plugin._retired
    with pytest.raises(RuntimeError, match="closed"):
        tuple(application.initialized_plugins())
    with host.plugin_preferences.open_application_plugins() as reopened:
        assert reopened[0].prefs["domain"] == "fr"
        assert reopened[0] is not plugin


def test_native_settings_arrive_before_constructor_and_survive_refresh(
    host, monkeypatch
):
    from LiuXin_alpha.plugins.base import Plugin

    class Native(Plugin):
        name = "Native test"
        preference_fields = {"count": {"type": "integer", "default": 3}}

        def __init__(self, path):
            super().__init__(path)
            self.constructed_with = self.settings.get("count")

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Native])
    with host.plugin_preferences.open_application_plugins() as plugins:
        (first,) = plugins
        assert first.constructed_with == 3
        first.settings.set("count", 8)
        application.initialize_plugins()
        second = application.find_plugin(Native.name)
        assert second.constructed_with == 8
        assert first.constructed_with == 3 and first._retired


@pytest.mark.parametrize(
    "values", [{"undeclared": True}, {"domain": "unknown-country"}]
)
def test_invalid_legacy_settings_are_retained_for_review(host, tmp_path, values):
    from LiuXin_alpha.metadata.web_sources.amazon import Amazon

    legacy = tmp_path / "metadata_sources" / "Amazon.com.json"
    legacy.parent.mkdir()
    legacy.write_text(json.dumps(values))
    with pytest.raises(PreferenceError) as error:
        host.plugin_preferences.application_preferences(Amazon)
    assert error.value.code == "migration_required"
    assert json.loads(legacy.read_text()) == values
    assert not host.plugin_manager.policy.path.exists()


def test_secret_adoption_requires_reference_and_never_persists_credential(
    host, tmp_path, monkeypatch
):
    from LiuXin_alpha.metadata.web_sources.isbndb import ISBNDB

    legacy = tmp_path / "metadata_sources" / "ISBNDB.json"
    legacy.parent.mkdir()
    legacy.write_text(json.dumps({"isbndb_key": "example-old-token"}))
    with pytest.raises(PreferenceError, match="need review"):
        host.plugin_preferences.application_preferences(ISBNDB)
    client = host.plugin_preferences.client(PreferenceScope("application:ISBNDB"))
    client.set("isbndb_key_env", "LIUXIN_TEST_ISBNDB_KEY")
    monkeypatch.setenv("LIUXIN_TEST_ISBNDB_KEY", "example-live-token")
    monkeypatch.setattr(application, "builtin_plugins", lambda: [ISBNDB])
    with host.plugin_preferences.open_application_plugins() as plugins:
        (plugin,) = plugins
        assert plugin._api_key() == "example-live-token"
        assert "example-live-token" not in json.dumps(
            plugin.settings.snapshot().document()
        )
    raw = host.plugin_manager.policy.path.read_bytes()
    assert b"example-old-token" not in raw and b"example-live-token" not in raw


def test_application_host_cannot_redirect_process_component_owner(
    host, monkeypatch, tmp_path
):
    monkeypatch.setattr(
        configuration,
        "configuration_directory",
        lambda: str(tmp_path / "another-owner"),
    )
    with pytest.raises(PreferenceError, match="another process configuration scope"):
        with host.plugin_preferences.open_application_plugins():
            pytest.fail("foreign process owner admitted")


def test_changed_class_schema_is_rejected_without_retargeting_existing_client(host):
    from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
    from LiuXin_alpha.plugins.base import Plugin

    class First(Plugin):
        name = "Pinned schema"
        preference_fields = {"count": {"type": "integer", "default": 3}}

    class Next(First):
        preference_schema_version = 2
        preference_fields = {"count": {"type": "integer", "default": 5}}

    client = host.plugin_preferences.application_preferences(First)
    with pytest.raises(PreferenceError) as error:
        host.plugin_preferences.application_preferences(Next)
    assert error.value.code == "schema_changed"
    client.set("count", 4)
    client.refresh()
    assert client.get("count") == 4
    fresh = PluginPreferencesService(host.plugin_manager, {})
    assert fresh.application_preferences(Next).get("count") == 4
