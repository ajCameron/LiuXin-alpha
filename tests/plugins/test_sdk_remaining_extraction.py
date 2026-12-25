"""Exercise independently authored SDK bases through their real host boundaries."""

from __future__ import annotations

import importlib
import pickle
import zipfile

import pytest


@pytest.mark.parametrize(
    "host_module,sdk_module,names",
    [
        (
            "utils.jobs.api",
            "api.jobs.backends",
            ("JobBackend", "JobRequest", "JobExecution"),
        ),
        (
            "storage.stores.encrypted",
            "api.storage.encryption",
            ("EncryptionKeyProviderAPI",),
        ),
        (
            "file_formats.pdb.formatreader",
            "api.formats.palm_formatreader",
            ("FormatReader",),
        ),
        (
            "file_formats.pdb.formatwriter",
            "api.formats.palm_formatwriter",
            ("FormatWriter",),
        ),
        (
            "caches.updates.field_updates",
            "api.cache_backends.updates.field_updates",
            ("ManyManyInTwoTableFieldUpdate",),
        ),
        (
            "caches.updates.table_updates",
            "api.cache_backends.updates.table_updates",
            ("OneManyInterlinkTableUpdate",),
        ),
        ("plugins.base", "api.application", ("PluginPreferences",)),
    ],
)
def test_old_paths_keep_canonical_type_identity(host_module, sdk_module, names):
    """Compatibility imports retain one nominal and serialization identity."""
    old = importlib.import_module("LiuXin_alpha." + host_module)
    new = importlib.import_module("LiuXin_alpha_plugins." + sdk_module)
    for name in names:
        assert getattr(old, name) is getattr(new, name)


def test_sdk_only_zip_plugin_runs_and_retires_through_native_host(tmp_path):
    """The ZIP loader accepts an SDK subclass and supplies its owning runtime."""
    from LiuXin_alpha_plugins.file_hooks import FileTypePluginBase

    from LiuXin_alpha.plugins.application import initialize_plugin
    from LiuXin_alpha.plugins.zipplugin import loader

    archive_path = tmp_path / "sdk-only.zip"
    with zipfile.ZipFile(archive_path, "w") as archive:
        archive.writestr(
            "__init__.py",
            "from LiuXin_alpha_plugins.file_hooks import FileTypePluginBase\n"
            "class External(FileTypePluginBase):\n"
            "    name = 'SDK extraction external fixture'\n"
            "    supported_platforms = ['linux', 'windows', 'osx']\n"
            "    minimum_calibre_version = (0, 0, 0)\n"
            "    def run(self, path_to_ebook):\n"
            "        return self.load_resources(['payload.txt'])['payload.txt'].decode()\n",
        )
        archive.writestr("payload.txt", "SDK-owned authoring, host-owned resources")
    cls = loader.load(str(archive_path))
    assert issubclass(cls, FileTypePluginBase)
    plugin = initialize_plugin(cls, str(archive_path))
    with plugin.operation(quick=True):
        assert plugin.run("unused") == "SDK-owned authoring, host-owned resources"
        with plugin.operation(quick=False):
            assert not plugin.quick
        assert plugin.quick
    assert not hasattr(plugin, "quick")
    plugin.retire()
    with pytest.raises(RuntimeError, match="retired"):
        with plugin.operation():
            pytest.fail("Retired plugin admitted work")

    from LiuXin_alpha.plugins.loading import build_plugins, retire_plugins

    fleet = build_plugins(
        [],
        {"SDK extraction external fixture": str(archive_path)},
        str(tmp_path),
        families=(FileTypePluginBase,),
    )
    try:
        assert len(fleet) == 1
        with fleet[0].operation():
            assert fleet[0].run("unused") == "SDK-owned authoring, host-owned resources"
    finally:
        retire_plugins(fleet)


def test_sdk_source_captures_host_configuration_and_keeps_caches():
    """SDK source authors get the same host construction and cache behaviour."""
    from LiuXin_alpha_plugins.metadata_sources import SourceBase

    from LiuXin_alpha.plugins.application import initialize_plugin

    class ExternalSource(SourceBase):
        name = "SDK extraction source fixture"

    source = initialize_plugin(ExternalSource, None)
    try:
        source.cache_isbn_to_identifier("9780306406157", "source-1")
        snapshot = source.dump_caches()
        source.load_caches(snapshot)
        assert source.cached_isbn_to_identifier("9780306406157") == "source-1"
        assert source.get_prefs() is source.prefs
    finally:
        source.retire()


def test_job_payload_roundtrip_preserves_legacy_lookup():
    """Existing import-based pickle references still resolve after extraction."""
    from LiuXin_alpha.utils.jobs.api import JobRequest

    request = JobRequest("example.jobs", "run", args=("雪",), kwargs={"retry": False})
    assert pickle.loads(pickle.dumps(request)) == request
    old_reference = b"cLiuXin_alpha.utils.jobs.api\nJobRequest\n."
    assert pickle.loads(old_reference) is JobRequest


def test_host_cache_values_preserve_mutability_and_singletons():
    """Extraction does not freeze caller-owned update records or duplicate sentinels."""
    from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
        TableTypes as SDKTableTypes,
    )
    from LiuXin_alpha_plugins.api.cache_backends.storage_tables_api.base_table_api import (
        null as sdk_null,
    )

    from LiuXin_alpha.caches.api.storage_cache_api import TableTypes, null
    from LiuXin_alpha.caches.updates.field_updates import OneOneInOneTableFieldUpdate

    values = {1: "before"}
    update = OneOneInOneTableFieldUpdate(values, {}, set(), set())
    values[1] = "after"
    assert update.added_maps[1] == "after"
    assert TableTypes is SDKTableTypes
    assert null is sdk_null
