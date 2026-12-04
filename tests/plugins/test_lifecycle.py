"""Exercise shared-instance admission, reentrancy, cleanup and retirement."""

import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from zipfile import ZipFile

import pytest

from LiuXin_alpha.plugins.base import Plugin


def test_operation_restores_nested_and_failed_call_state():
    plugin = Plugin(None)
    plugin.mode = "idle"
    with plugin.operation(mode="outer", temporary=True):
        with pytest.raises(ValueError), plugin.operation(mode="inner"):
            assert plugin.mode == "inner"
            raise ValueError("operation failed")
        assert plugin.mode == "outer"
        with pytest.raises(RuntimeError, match="own operation"):
            plugin.retire()
    assert plugin.mode == "idle"
    assert not hasattr(plugin, "temporary")


def test_custom_resource_context_cannot_bypass_host_mutation_guard():
    from LiuXin_alpha.plugins.lifecycle import mutation_scope

    class CustomResources(Plugin):
        def __enter__(self):
            pass

        def __exit__(self, *args):
            pass

    plugin = CustomResources(None)
    with plugin.operation():
        with (
            pytest.raises(RuntimeError, match="callbacks cannot mutate"),
            mutation_scope(),
        ):
            pytest.fail("custom resource context bypassed callback guard")
    with mutation_scope():
        plugin.retire()


def test_retirement_waits_for_admitted_operation_and_rejects_future_work():
    entered, release, retiring, retired = Event(), Event(), Event(), Event()
    shutdowns = []

    class ResourcePlugin(Plugin):
        def shutdown(self):
            shutdowns.append(self)

    plugin = ResourcePlugin(None)

    def operation():
        with plugin.operation():
            entered.set()
            assert release.wait(10)
            assert not shutdowns

    def retire():
        retiring.set()
        plugin.retire()
        retired.set()

    with ThreadPoolExecutor(max_workers=2) as executor:
        work = executor.submit(operation)
        assert entered.wait(10)
        retirement = executor.submit(retire)
        try:
            assert retiring.wait(10)
            assert not retired.wait(0.1)
        finally:
            release.set()
        work.result(timeout=10)
        retirement.result(timeout=10)
    plugin.retire()
    assert shutdowns == [plugin]
    with pytest.raises(RuntimeError, match="retired"), plugin.operation():
        pytest.fail("retired plugin admitted work")


@pytest.mark.parametrize("native", [False, True])
def test_nested_zip_resources_cleanup_exactly_their_own_paths(tmp_path, native):
    archive = tmp_path / "plugin.zip"
    with ZipFile(archive, "w") as stream:
        stream.writestr("resource.txt", "resource")
        if native:
            stream.writestr("example.so", b"not loaded by this test")
    plugin = Plugin(archive)
    before = sys.path[:]
    with plugin:
        outer = sys.path[0]
        with plugin:
            inner = sys.path[0]
            assert inner is not outer
        assert sys.path[0] is outer
        if native:
            assert not Path(inner).exists()
            assert (Path(outer) / "resource.txt").read_text() == "resource"
    assert sys.path == before
    if native:
        assert not Path(outer).exists()


def test_failed_resource_entry_releases_instance_lock(tmp_path):
    plugin = Plugin(tmp_path / "missing.zip")
    with pytest.raises(FileNotFoundError), plugin:
        pytest.fail("missing archive entered")
    plugin.plugin_path = None
    with ThreadPoolExecutor(max_workers=1) as executor:
        executor.submit(plugin.retire).result(timeout=10)


def test_borrowed_dispatch_does_not_own_instance_cleanup():
    from LiuXin_alpha.file_formats import plugin_runtime

    shutdowns = []

    class Borrowed(Plugin):
        def shutdown(self):
            shutdowns.append(self)

    plugin = Borrowed(None)
    previous = plugin_runtime._initialized_plugins
    try:
        plugin_runtime.bind_plugins([plugin])
        plugin_runtime.reset_plugins()
        assert shutdowns == []
        with plugin.operation():
            pass
        plugin.retire()
        assert shutdowns == [plugin]
    finally:
        if previous is not None:
            plugin_runtime.bind_plugins(previous)
