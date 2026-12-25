"""Opt-in clean-wheel inventory contract, without importing checkout packages."""

import os
import subprocess
from pathlib import Path

import pytest


def test_installed_standard_management(tmp_path):
    executable = os.environ.get("LIUXIN_PLUGIN_INSTALLED_PYTHON")
    if not executable:
        pytest.skip(
            "Set LIUXIN_PLUGIN_INSTALLED_PYTHON to a clean standard-bundle environment"
        )
    script = r"""
import json, sys, socket
from importlib import metadata
from pathlib import Path
def forbidden(*args, **kwargs):
    raise AssertionError("Passive inventory executed a plugin or opened a socket")
metadata.EntryPoint.load = forbidden
class ForbiddenSocket(socket.socket):
    def __new__(cls, *args, **kwargs):
        return forbidden()
socket.socket = ForbiddenSocket
from LiuXin_alpha.plugins.management.service import PluginManager
manager = PluginManager(Path(sys.argv[1]) / "components")
rows = manager.list()
snapshot = manager.registry.snapshot()
assert snapshot.describe("provider:opds").parent_id == "distribution:liuxin-alpha"
assert snapshot.describe("provider:local-files").parent_id == "distribution:liuxin-alpha"
reference = snapshot.resolve("provider:opds")
assert reference.location
from LiuXin_alpha.plugins.management.schema import descriptor
assert descriptor("opds", snapshot=snapshot)["fields"]
assert all(row.family == "provider" for row in manager.list(family="provider"))
missing = manager.describe("legacy:device-drivers")
assert missing.support_status == "unavailable" and missing.available is False
assert missing.actions == ()
assert manager.describe("legacy:abstract-plugin-api").support_status == "retired"
providers = [row for row in rows if row.family == "provider"]
expected = {"local-files", "opds", "gutenberg", "openlibrary", "google-books", "internet-archive", "wikidata", "calibre"}
assert expected <= {row.name for row in providers}
providers = [row for row in providers if row.name in expected]
for row in providers:
    assert row.reason is None, row
    assert manager.configuration(row.id)["schema"]["fields"]
assert not manager.directory.exists()
assert not any(name.startswith("liuxin_provider_") for name in sys.modules)
assert "LiuXin_alpha.plugins.application" not in sys.modules
receipt = manager.change("configure", {"id":"source:books", "plugin":"openlibrary", "options":{}, "expected_revision":None}, "installed-create")
assert receipt["state"] == "succeeded"
manager.change("disable", {"id":"provider:openlibrary"}, "installed-disable")
assert not manager.describe("source:books").enabled
assert snapshot.describe("provider:openlibrary").enabled is True
import inspect
from types import SimpleNamespace
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.program_services.plugins import plugins_query
assert "runtime" in inspect.signature(plugins_query).parameters
with create_core(library=SimpleNamespace(database=object()), preferences={}, plugin_manager=manager) as core:
    assert core.query("plugins.describe", {"id":"source:books"})["enabled"] is False
    assert core.query("commands.outcome", {"command_id":"installed-create"})["state"] == "succeeded"
from LiuXin_alpha.plugins import application, configuration
from LiuXin_alpha.plugins.base import Plugin
from LiuXin_alpha.core.plugin_preferences import PluginPreferencesService
class Example(Plugin):
    name = "Installed lifecycle example"
    preference_fields = {"count": {"type": "integer", "default": 3}}
application.builtin_plugins = lambda: [Example]
service = PluginPreferencesService(PluginManager(Path(configuration.configuration_directory())), {})
with service.open_application_plugins() as plugins:
    plugin, = plugins
    assert plugin.settings.get("count") == 3
    with plugin.operation(temporary=True):
        assert plugin.temporary
    assert not hasattr(plugin, "temporary")
assert plugin._retired
print(json.dumps({"providers":len(providers), "rows":len(rows)}))
"""
    environment = {
        key: value
        for key, value in os.environ.items()
        if key not in ("PYTHONPATH", "LIUXIN_BASE_DIR")
    }
    environment.update(
        LIUXIN_CONFIG_DIR=str(tmp_path / "settings"),
        LIUXIN_PREFS_DIR=str(tmp_path / "preferences"),
    )
    result = subprocess.run(
        [executable, "-c", script, str(tmp_path)],
        cwd=tmp_path,
        env=environment,
        text=True,
        capture_output=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert '"providers": 8' in result.stdout
    assert Path(executable).is_file()
