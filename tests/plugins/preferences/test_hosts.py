"""Preference injection precedes initialization and captured workers never retarget."""

from tests.support.runtime_imports import application_import_root

import os
import subprocess
import sys
from contextlib import contextmanager
from pathlib import Path

import pytest
from LiuXin_alpha_plugins.preferences import (
    CapturedPluginPreferences,
    PluginPreferencesClient,
    PreferenceError,
    PreferenceScope,
)
from LiuXin_alpha_plugins.preferences.schema import PreferenceDeclaration
from LiuXin_alpha_plugins.providers.api import (
    BaseProvider,
    ProviderDescription,
    ProviderUnavailable,
)
from LiuXin_alpha_plugins.providers.plugin import ProviderPlugin

from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService

from .test_providers import runtime


def test_provider_context_keeps_revision_and_profile_after_retirement(
    manager, monkeypatch
):
    seen = []

    @contextmanager
    def factory(pid, options):
        raise AssertionError("preference-aware hook was bypassed")
        yield

    @contextmanager
    def context_factory(pid, options, settings):
        seen.append((options, settings.snapshot().document()))

        class Source(BaseProvider):
            description = ProviderDescription(pid, "example", "Example")

        yield Source()

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin(
            "example", factory, context_factory=context_factory
        ),
    )
    with runtime(manager) as core:
        bound = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        bound.update({"root": "/default"})
        bound.refresh()
        bound.create_profile("night", {"root": "/night"})
        night = bound.with_profile("night")
        document = night.snapshot().document()
        night.delete_profile()
        manager.sources.configure("books", "example", {"root": "/changed"})
        for _ in range(2):
            with manager.sources.open(
                "books", document["revision"], preferences=document
            ):
                pass
        assert all(
            options["root"] == "/night" and saved["target"]["profile"] == "night"
            for options, saved in seen
        )
        assert not CapturedPluginPreferences(document).durable_writes
        bad = {**document, "revision": "0" * 64}
        with pytest.raises(ProviderUnavailable):
            with manager.sources.open("books", document["revision"], preferences=bad):
                pass


def test_legacy_mapping_adapter_uses_injected_owner_before_constructor(tmp_path):
    from LiuXin_alpha.plugins.base import Plugin
    from LiuXin_alpha.plugins.management.service import PluginManager
    from LiuXin_alpha.plugins.preferences.host import (
        LegacyPreferencesAdapter,
        initialization_preferences,
    )

    service = PluginPreferencesService(
        PluginManager(tmp_path),
        {},
        (
            PreferenceDeclaration(
                "application:Example", {"limit": {"type": "integer", "default": 2}}
            ),
        ),
    )
    bound = PluginPreferencesClient(service, PreferenceScope("application:Example"))

    class Example(Plugin):
        name = "Example"

        def __init__(self, path):
            super().__init__(path)
            self.initial = self.settings.get("limit")

    with initialization_preferences(bound):
        plugin = Example(None)
    assert plugin.initial == 2
    adapter = LegacyPreferencesAdapter(plugin.settings)
    adapter["limit"] = 5
    assert plugin.settings.get("limit") == 5
    assert Plugin(None).settings is None
    retained = LegacyPreferencesAdapter(CapturedPluginPreferences(bound.snapshot()))
    with pytest.raises(PreferenceError):
        retained["limit"] = 7
    assert PluginPreferencesClient(service, bound.scope).get("limit") == 5
    adapter.clear()
    assert adapter["limit"] == 2


def test_passive_contract_and_standalone_format_dont_start_core(tmp_path):
    code = """
import sys
from LiuXin_alpha_plugins.preferences import CapturedPluginPreferences, PluginPreferencesClient
from LiuXin_alpha_plugins.preferences.schema import PreferenceDeclaration
PreferenceDeclaration("extension:standalone", {"value": {"type": "integer", "default": 1}})
assert not any(name == "LiuXin_alpha.core" or name.startswith("LiuXin_alpha.core.") for name in sys.modules)
from LiuXin_alpha.file_formats.conversion.plugin import InputFormatPlugin
assert InputFormatPlugin(None).settings is None
assert "LiuXin_alpha.core.runtime" not in sys.modules
"""
    env = dict(
        os.environ,
        PYTHONPATH=str(application_import_root(Path(__file__).resolve().parents[3])),
        LIUXIN_CONFIG_DIR=str(tmp_path / "components"),
        LIUXIN_PREFS_DIR=str(tmp_path / "preferences"),
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=tmp_path,
        env=env,
        text=True,
        capture_output=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert not (tmp_path / "components").exists()


def test_live_host_supplies_a_writable_core_client_before_factory(manager, monkeypatch):
    observed = []

    @contextmanager
    def unused(*args):
        raise AssertionError("context hook bypassed")
        yield

    @contextmanager
    def initialize(pid, options, settings):
        assert settings.durable_writes
        assert settings.get("root") == options["root"] == "/admitted"
        receipt = settings.set("root", "/future", command_id="plugin-self-update")
        observed.append(receipt)
        assert settings.get("root") == "/admitted"

        class Source(BaseProvider):
            description = ProviderDescription(pid, "example", "Example")

        yield Source()

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin("example", unused, context_factory=initialize),
    )
    with runtime(manager) as core:
        manager.sources.configure("books", "example", {"root": "/admitted"})
        with core.plugin_preferences.open_provider("books"):
            assert manager.sources.get("books").options["root"] == "/future"
        assert (
            core.query("commands.outcome", {"command_id": "plugin-self-update"})[
                "result"
            ]
            == observed[0]
        )
