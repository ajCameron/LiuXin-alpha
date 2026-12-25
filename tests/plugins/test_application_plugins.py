"""Exercise application startup, shared priority policy and registry publication."""

from __future__ import annotations

import io
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

import pytest

from LiuXin_alpha.file_formats import plugin_defaults, plugin_runtime
from LiuXin_alpha.file_formats.conversion.plugin import InputFormatPlugin
from LiuXin_alpha.plugins import application, configuration
from LiuXin_alpha.plugins.zipplugin import loader
from tests.support.plugin_runtime import isolated_plugin_runtime
from tests.support.runtime_imports import application_import_root


@pytest.fixture
def registry(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """Keep settings, providers and both process registries local to each test."""
    settings = {
        "plugins": {},
        "plugin_customization": {},
        "disabled_plugins": set(),
        "enabled_plugins": set(),
    }
    for module in (application, plugin_runtime, plugin_defaults, configuration):
        monkeypatch.setattr(module, "config", settings)
    monkeypatch.setattr(application, "plugin_dir", str(tmp_path))
    monkeypatch.setattr(plugin_defaults, "plugin_dir", str(tmp_path))
    monkeypatch.setattr(application, "_initialized_plugins", None)
    monkeypatch.setattr(application, "_initializing", False)
    monkeypatch.setattr(application, "_stopped", False)
    with isolated_plugin_runtime():
        yield settings


@pytest.mark.parametrize("module", ("application", "contracts", "builtins"))
def test_import_does_not_discover_or_initialize_plugins(tmp_path: Path, module: str):
    script = f"""
import importlib
import sys
from LiuXin_alpha.plugins.base import Plugin
def unexpected(self):
    raise AssertionError('import started a plugin')
Plugin.initialize = unexpected
importlib.import_module('LiuXin_alpha.plugins.{module}')
from LiuXin_alpha.plugins import application
from LiuXin_alpha.file_formats import plugin_runtime
assert application._initialized_plugins is None
assert plugin_runtime._initialized_plugins is None
assert 'LiuXin_alpha.plugins.builtins.registry' not in sys.modules
assert 'LiuXin_alpha.file_formats.plugin_defaults' not in sys.modules
assert not [m for m in sys.modules if m.startswith(('LiuXin_alpha.metadata',
    'LiuXin_alpha.catalog', 'LiuXin_alpha.library', 'LiuXin_alpha.surfaces'))]
"""
    result = subprocess.run(
        [sys.executable, "-c", script],
        capture_output=True,
        text=True,
        timeout=30,
        env={
            **os.environ,
            "LIUXIN_BASE_DIR": str(tmp_path),
            "PYTHONPATH": str(
                application_import_root(Path(__file__).resolve().parents[2])
            ),
        },
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("host", (False, True))
def test_priority_and_ties_match_for_standalone_and_host(registry, monkeypatch, host):
    calls = []

    class Bundled(InputFormatPlugin):
        name = "Bundled"
        file_types = {"example"}
        priority = 1

        def initialize(self):
            calls.append(self.name)

    class External(Bundled):
        name = "External"

    class Preferred(Bundled):
        name = "Preferred"
        priority = 10

    registry["plugins"][External.name] = "external.zip"
    registry["plugin_customization"][Preferred.name] = "configured"
    monkeypatch.setattr(loader, "load", lambda path: External)
    for owner in (application, plugin_defaults):
        monkeypatch.setattr(owner, "builtin_plugins", lambda: [Bundled, Preferred])
    if host:
        application.initialize_plugins()
    assert plugin_runtime.plugin_for_input_format("example").name == "Preferred"
    assert (
        plugin_runtime.plugin_for_input_format("example").site_customization
        == "configured"
    )
    plugins = tuple(plugin_runtime.initialized_plugins())
    assert [plugin.name for plugin in plugins] == ["Preferred", "External", "Bundled"]
    assert calls == ["External", "Bundled", "Preferred"]
    if host:
        assert tuple(application.initialized_plugins()) == plugins
        assert calls == ["External", "Bundled", "Preferred"]


def test_conflicting_installed_name_does_not_delete_files_or_reinitialize(
    registry, monkeypatch, tmp_path
):
    archive = tmp_path / "Conflict.zip"
    archive.write_bytes(b"user archive")
    registry["plugins"]["Conflict"] = str(archive)
    calls = []

    class Conflict(InputFormatPlugin):
        name = "Conflict"

        def initialize(self):
            calls.append(self)

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Conflict])
    monkeypatch.setattr(
        loader, "load", lambda path: pytest.fail("conflicting ZIP loaded")
    )
    assert application.find_plugin("Conflict") is calls[0]
    assert application.find_plugin("Conflict") is calls[0]
    assert len(calls) == 1
    assert archive.read_bytes() == b"user archive"
    assert registry["plugins"] == {"Conflict": str(archive)}


def test_failed_discovery_can_retry_first_startup(registry, monkeypatch):
    def unavailable():
        raise RuntimeError("discovery failed")

    monkeypatch.setattr(application, "builtin_plugins", unavailable)
    with pytest.raises(RuntimeError, match="discovery failed"):
        tuple(application.initialized_plugins())
    assert plugin_runtime._initialized_plugins is None
    assert application._initialized_plugins is None
    assert application._initializing is False
    monkeypatch.setattr(application, "builtin_plugins", lambda: [])
    assert tuple(application.initialized_plugins()) == ()
    assert plugin_runtime._initialized_plugins == []


def test_refresh_retires_owned_instances_after_publishing_replacement(
    registry, monkeypatch
):
    closed = []
    selected_at_cleanup = []

    class Owned(InputFormatPlugin):
        name = "Owned"

        def shutdown(self):
            closed.append(self)
            selected_at_cleanup.append(application.find_plugin(self.name))

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Owned])
    application.initialize_plugins()
    first = application.find_plugin("Owned")
    application.initialize_plugins()
    second = application.find_plugin("Owned")
    assert first is not second
    assert closed == [first]
    assert selected_at_cleanup == [second]
    with pytest.raises(RuntimeError, match="retired"), first.operation():
        pytest.fail("retired instance ran")


def test_startup_interrupt_cleans_new_instances_and_keeps_old_fleet(
    registry, monkeypatch
):
    closed = []

    class Stable(InputFormatPlugin):
        name = "Stable"

    class New(InputFormatPlugin):
        name = "New"

        def shutdown(self):
            closed.append(self.name)

    class Interrupted(New):
        name = "Interrupted"

        def initialize(self):
            raise KeyboardInterrupt

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Stable])
    application.initialize_plugins()
    previous = application.find_plugin("Stable")
    monkeypatch.setattr(application, "builtin_plugins", lambda: [New, Interrupted])
    with pytest.raises(KeyboardInterrupt):
        application.initialize_plugins()
    assert closed == ["Interrupted", "New"]
    assert application.find_plugin("Stable") is previous
    with previous.operation():
        pass


def test_cleanup_failure_reports_error_without_resurrecting_old_fleet(
    registry, monkeypatch
):
    class BrokenCleanup(InputFormatPlugin):
        name = "Cleanup"

        def shutdown(self):
            raise ValueError("cleanup failed")

    class Replacement(InputFormatPlugin):
        name = "Replacement"

    monkeypatch.setattr(application, "builtin_plugins", lambda: [BrokenCleanup])
    application.initialize_plugins()
    monkeypatch.setattr(application, "builtin_plugins", lambda: [Replacement])
    with pytest.raises(ExceptionGroup, match="shutdown failed"):
        application.initialize_plugins()
    assert [p.name for p in application.initialized_plugins()] == ["Replacement"]
    assert [p.name for p in plugin_runtime.initialized_plugins()] == ["Replacement"]


def test_refresh_does_not_block_running_callback_lookup(registry, monkeypatch):
    running, building, looked_up = Event(), Event(), Event()
    calls = []

    class Example(InputFormatPlugin):
        name = "Callback fixture"

        def initialize(self):
            calls.append(self)
            if len(calls) == 2:
                building.set()
                assert looked_up.wait(5), "refresh blocked callback lookup"

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Example])
    application.initialize_plugins()
    first = application.find_plugin(Example.name)

    def operation():
        with first.operation():
            running.set()
            assert building.wait(5)
            assert application.find_plugin(Example.name) is first
            assert tuple(plugin_runtime.initialized_plugins()) == (first,)
            looked_up.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        active = executor.submit(operation)
        assert running.wait(5)
        refresh = executor.submit(application.initialize_plugins)
        active.result(timeout=10)
        refresh.result(timeout=10)
    assert first._retired
    assert application.find_plugin(Example.name) is calls[1]


def test_callback_may_lookup_but_cannot_refresh_or_shutdown_host(registry, monkeypatch):
    monkeypatch.setattr(application, "builtin_plugins", lambda: [InputFormatPlugin])
    application.initialize_plugins()
    plugin = next(application.initialized_plugins())
    with plugin.operation():
        assert next(application.initialized_plugins()) is plugin
        for mutation in (
            application.initialize_plugins,
            application.shutdown_plugins,
            plugin_runtime.reset_plugins,
        ):
            with pytest.raises(RuntimeError, match="callbacks cannot mutate"):
                mutation()
    assert not plugin._retired


def test_shutdown_detaches_once_and_requires_explicit_reopen(registry, monkeypatch):
    closed = []

    class Example(InputFormatPlugin):
        def shutdown(self):
            closed.append(self)

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Example])
    application.initialize_plugins()
    first = next(application.initialized_plugins())
    application.shutdown_plugins()
    application.shutdown_plugins()
    assert closed == [first]
    assert tuple(plugin_runtime.initialized_plugins()) == ()
    with pytest.raises(RuntimeError, match="closed"):
        tuple(application.initialized_plugins())
    application.initialize_plugins()
    assert next(application.initialized_plugins()) is not first


@pytest.mark.parametrize("host", (False, True))
def test_failed_provider_restores_streams_before_next_provider(
    registry, monkeypatch, host
):
    stdout, stderr = sys.stdout, sys.stderr

    class Broken(InputFormatPlugin):
        name = "Broken"

        def initialize(self):
            sys.stdout, sys.stderr = io.StringIO(), io.StringIO()
            raise ValueError("failed provider")

    class Healthy(InputFormatPlugin):
        name = "Healthy"
        file_types = {"example"}

        def initialize(self):
            assert sys.stdout is stdout and sys.stderr is stderr

    for owner in (application, plugin_defaults):
        monkeypatch.setattr(owner, "builtin_plugins", lambda: [Broken, Healthy])
    if host:
        application.initialize_plugins()
    assert plugin_runtime.plugin_for_input_format("example").name == "Healthy"
    assert sys.stdout is stdout and sys.stderr is stderr


def test_interrupted_refresh_restores_previous_binding_and_streams(
    registry, monkeypatch
):
    class Working(InputFormatPlugin):
        name = "Working"
        file_types = {"example"}

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Working])
    application.initialize_plugins()
    previous = application.find_plugin("Working")
    stdout, stderr = sys.stdout, sys.stderr

    class Interrupted(Working):
        def initialize(self):
            sys.stdout, sys.stderr = io.StringIO(), io.StringIO()
            raise KeyboardInterrupt

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Interrupted])
    with pytest.raises(KeyboardInterrupt):
        application.initialize_plugins()
    assert sys.stdout is stdout and sys.stderr is stderr
    assert application.find_plugin("Working") is previous
    assert plugin_runtime.plugin_for_input_format("example") is previous


def test_concurrent_and_reentrant_lookups_do_not_start_duplicate_registries(
    registry, monkeypatch
):
    entered, release = Event(), Event()
    calls = []

    class Reentrant(InputFormatPlugin):
        name = "Reentrant"
        file_types = {"example"}

        def initialize(self):
            calls.append(self)
            assert tuple(application.initialized_plugins()) == ()
            assert tuple(plugin_runtime.initialized_plugins()) == ()
            entered.set()
            assert release.wait(10)

    monkeypatch.setattr(application, "builtin_plugins", lambda: [Reentrant])
    monkeypatch.setattr(
        plugin_defaults,
        "build_plugins",
        lambda: pytest.fail("duplicate standalone startup"),
    )
    with ThreadPoolExecutor(max_workers=2) as executor:
        first = executor.submit(lambda: tuple(application.initialized_plugins()))
        try:
            assert entered.wait(10)
            second = executor.submit(lambda: tuple(application.initialized_plugins()))
        finally:
            release.set()
        assert first.result(timeout=10) == second.result(timeout=10) == tuple(calls)
    assert len(calls) == 1
