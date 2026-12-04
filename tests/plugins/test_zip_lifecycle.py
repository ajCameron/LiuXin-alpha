"""Real ZIP upgrades preserve complete generations and recover failed publication."""

import sys
from pathlib import Path
from zipfile import ZipFile

import pytest

from LiuXin_alpha.file_formats import plugin_defaults, plugin_runtime
from LiuXin_alpha.plugins import application, configuration, installation
from LiuXin_alpha.plugins.zipplugin import loader


def make_zip(path: Path, version: int, *, broken: bool = False) -> None:
    with ZipFile(path, "w") as archive:
        archive.writestr("plugin-import-name-liuxin_upgrade_test.txt", "")
        archive.writestr("helper.py", f"VALUE = {version}\n")
        archive.writestr(
            "__init__.py",
            "from LiuXin_alpha.plugins.base import Plugin\n"
            "from .helper import VALUE\n"
            + ("raise ValueError('broken upgrade')\n" if broken else "")
            + "class Example(Plugin):\n"
            "    name = 'Upgrade fixture'\n"
            "    supported_platforms = ['linux', 'windows', 'osx']\n"
            f"    version = ({version}, 0, 0)\n"
            "    helper_value = VALUE\n",
        )


@pytest.fixture
def zip_host(monkeypatch, tmp_path):
    settings = {
        "plugins": {},
        "plugin_customization": {},
        "disabled_plugins": set(),
        "enabled_plugins": set(),
    }
    for module in (application, configuration, plugin_defaults, plugin_runtime):
        monkeypatch.setattr(module, "config", settings)
    monkeypatch.setattr(application, "make_config_dir", lambda: None)
    monkeypatch.setattr(application, "builtin_plugins", lambda: [])
    monkeypatch.setattr(application, "plugin_dir", str(tmp_path))
    monkeypatch.setattr(application, "_initialized_plugins", None)
    monkeypatch.setattr(application, "_initializing", False)
    monkeypatch.setattr(application, "_stopped", False)
    monkeypatch.setattr(application, "_preferences_factory", None)
    previous = plugin_runtime._initialized_plugins
    plugin_runtime.reset_plugins()
    for field in ("loaded_plugins", "_archive_signatures", "_classes", "_generations"):
        monkeypatch.setattr(loader, field, {})
    yield settings
    for name in tuple(sys.modules):
        if name == "calibre_plugins.liuxin_upgrade_test" or name.startswith(
            "calibre_plugins.liuxin_upgrade_test."
        ):
            del sys.modules[name]
    if previous is None:
        plugin_runtime.reset_plugins()
    else:
        plugin_runtime.bind_plugins(previous)


def test_reload_replaces_helpers_and_rejects_old_generation(zip_host, tmp_path):
    archive = tmp_path / "candidate.zip"
    make_zip(archive, 1)
    first = loader.load(archive)
    assert loader.load(archive) is first
    old = first(archive)
    make_zip(archive, 2)
    second = loader.load(archive)
    assert second.version == (2, 0, 0)
    assert second.helper_value == 2
    assert first.helper_value == 1
    with pytest.raises(RuntimeError, match="generation was replaced"), old.operation():
        pytest.fail("obsolete ZIP instance admitted")
    old.retire()  # Obsolete instances still support resource cleanup.


def test_failed_reload_restores_old_namespace_and_admission(zip_host, tmp_path):
    archive = tmp_path / "old.zip"
    incoming = tmp_path / "broken.zip"
    make_zip(archive, 1)
    first = loader.load(archive)
    original_module = sys.modules[first.__module__]
    original_helper = sys.modules[first.__module__ + ".helper"]
    make_zip(incoming, 2, broken=True)
    with pytest.raises(ValueError, match="broken upgrade"):
        loader.load(incoming)
    assert sys.modules[first.__module__] is original_module
    assert sys.modules[first.__module__ + ".helper"] is original_helper
    assert loader.loaded_plugins["liuxin_upgrade_test"][0] == str(archive)
    with first(archive).operation():
        assert first.helper_value == 1


@pytest.mark.parametrize("fault", ["copy", "replace", "configuration"])
def test_failed_upgrade_preserves_archive_config_and_runtime(
    zip_host, tmp_path, monkeypatch, fault
):
    source = tmp_path / "source.zip"
    incoming = tmp_path / "incoming.zip"
    make_zip(source, 1)
    first = application.add_plugin(source)
    installed = Path(zip_host["plugins"][first.name])
    before = installed.read_bytes()
    make_zip(incoming, 2)

    def fail(*args, **kwargs):
        raise OSError("injected publication failure")

    if fault == "copy":
        monkeypatch.setattr(installation.shutil, "copyfile", fail)
    elif fault == "replace":
        monkeypatch.setattr(installation.os, "replace", fail)
    else:

        class Unwritable(dict):
            def __setitem__(self, key, value):
                raise OSError("injected publication failure")

        monkeypatch.setattr(application, "config", Unwritable(zip_host))
    with pytest.raises(OSError, match="injected publication failure"):
        application.add_plugin(incoming)
    assert installed.read_bytes() == before
    assert zip_host["plugins"] == {first.name: str(installed)}
    assert application.find_plugin(first.name) is first
    with first.operation():
        assert first.helper_value == 1
    assert not list(tmp_path.glob(".plugin-*.zip"))


def test_successful_upgrade_uses_published_archive_and_new_helpers(zip_host, tmp_path):
    source = tmp_path / "source.zip"
    incoming = tmp_path / "incoming.zip"
    make_zip(source, 1)
    first = application.add_plugin(source)
    make_zip(incoming, 2)
    second = application.add_plugin(incoming)
    incoming.unlink()
    assert second is application.find_plugin(first.name)
    assert second.helper_value == 2
    assert (
        Path(second.plugin_path).read_bytes()
        == Path(zip_host["plugins"][first.name]).read_bytes()
    )
    with second.operation():
        assert second.load_resources(["helper.py"])["helper.py"] == b"VALUE = 2\n"


def test_cleanup_failure_keeps_committed_upgrade_coherent(
    zip_host, tmp_path, monkeypatch
):
    source = tmp_path / "source.zip"
    incoming = tmp_path / "incoming.zip"
    make_zip(source, 1)
    first = application.add_plugin(source)
    make_zip(incoming, 2)

    def fail():
        raise OSError("old resource could not close")

    monkeypatch.setattr(first, "shutdown", fail)
    with pytest.raises(ExceptionGroup, match="shutdown failed"):
        application.add_plugin(incoming)
    second = application.find_plugin(first.name)
    assert first._retired
    assert second is not first
    assert second.helper_value == 2
    assert Path(zip_host["plugins"][first.name]).read_bytes() == incoming.read_bytes()
    with second.operation():
        from calibre_plugins.liuxin_upgrade_test import helper

        assert helper.VALUE == 2


@pytest.mark.parametrize("fault", ["rename", "configuration"])
def test_failed_removal_retains_installed_plugin(
    zip_host, tmp_path, monkeypatch, fault
):
    source = tmp_path / "source.zip"
    make_zip(source, 1)
    first = application.add_plugin(source)
    archive = Path(first.plugin_path)
    original = archive.read_bytes()

    if fault == "rename":

        def fail(*args):
            raise PermissionError("cannot withdraw archive")

        monkeypatch.setattr(installation.os, "replace", fail)
    else:

        class Unwritable(dict):
            def __setitem__(self, key, value):
                raise PermissionError("cannot update configuration")

        monkeypatch.setattr(application, "config", Unwritable(zip_host))
    with pytest.raises(PermissionError):
        application.remove_plugin(first)
    assert archive.read_bytes() == original
    assert application.find_plugin(first.name) is first
    with first.operation():
        pass


def test_removal_retires_dispatch_without_deleting_original_download(
    zip_host, tmp_path
):
    source = tmp_path / "source.zip"
    make_zip(source, 1)
    plugin = application.add_plugin(source)
    assert application.remove_plugin(plugin)
    assert plugin._retired
    assert source.exists()
    assert not Path(plugin.plugin_path).exists()
    assert application.find_plugin(plugin.name) is None
    assert not application.remove_plugin(plugin)


def test_failure_at_installed_path_rolls_back_validated_upgrade(zip_host, tmp_path):
    source = tmp_path / "source.zip"
    incoming = tmp_path / "incoming.zip"
    make_zip(source, 1)
    first = application.add_plugin(source)
    installed = Path(first.plugin_path)
    before = installed.read_bytes()
    make_zip(incoming, 2)
    with ZipFile(incoming, "a") as archive:
        archive.writestr("install_check.py", "")
        # Build a single replacement member to avoid ZIP duplicate-member rules.
        members = {name: archive.read(name) for name in archive.namelist()}
    members["__init__.py"] += (
        b"    def initialize(self):\n"
        b"        if str(self.plugin_path).endswith('Upgrade fixture.zip'):\n"
        b"            raise ValueError('published path failed')\n"
    )
    with ZipFile(incoming, "w") as archive:
        for name, content in members.items():
            archive.writestr(name, content)
    from LiuXin_alpha.errors import InvalidPlugin

    with pytest.raises(InvalidPlugin, match="published archive"):
        application.add_plugin(incoming)
    assert installed.read_bytes() == before
    assert application.find_plugin(first.name) is first
    with first.operation():
        pass
