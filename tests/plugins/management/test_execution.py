"""Policy enforcement at host loading and independent durable worker boundaries."""

import json
from contextlib import contextmanager

import pytest
from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.workflow_delivery import WorkflowHandler, publish
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.worker import JobWorker
from LiuXin_alpha.plugins.management.models import PluginManagementError
from LiuXin_alpha.plugins.provider_builtins import local_files
from LiuXin_alpha.plugins.provider_host import (
    ProviderConfiguration,
    open_provider_plugins,
)
from tests.core.test_native_metadata_postgres_live import pg_database as pg_database
from tests.core.test_providers import provider
from tests.core.test_workflow_delivery import delivery_service
from tests.databases.caches.test_metadata_api import metadata_db as metadata_db
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def test_disabled_contribution_never_loads_entry_point(manager):
    manager.change("disable", {"id": "provider:example"}, "disable")
    with pytest.raises(PluginManagementError):
        with open_provider_plugins(
            [ProviderConfiguration("example", "books")],
            admission=manager.policy.require,
        ):
            pytest.fail("disabled plugin opened")


def test_host_rechecks_open_instance_policy_and_closes(manager, installed):
    source = provider()
    closed = []

    @contextmanager
    def factory(identity, options):
        try:
            yield source
        finally:
            closed.append(True)

    installed["liuxin.providers"][0].load = lambda: ProviderPlugin("example", factory)
    with open_provider_plugins(
        [ProviderConfiguration("example", "local-books")],
        admission=manager.policy.require,
    ) as providers:
        assert providers[0].enumerate_records().items
        manager.change("disable", {"id": "provider:example"}, "disable")
        with pytest.raises(PluginManagementError):
            providers[0].enumerate_records()
        assert not closed
    assert closed == [True]


def test_admitted_stream_finishes_after_disable(manager):
    from io import BytesIO

    from liuxin_alpha_plugins.providers.api import (
        BaseProvider,
        ExternalAssetDescriptor,
        ProviderAssetRef,
        ProviderAssetStream,
        ProviderCapabilities,
        ProviderDescription,
        ProviderRecordRef,
    )
    from liuxin_alpha_plugins.providers.guarded import GuardedProvider

    closed = []
    asset = ExternalAssetDescriptor(
        ProviderAssetRef("stream", "book"),
        ProviderRecordRef("stream", "book", "1"),
        size_bytes=5,
    )

    class Source(BaseProvider):
        description = ProviderDescription(
            "stream", "example", "Stream", ProviderCapabilities(open_asset=True)
        )

        @contextmanager
        def open_asset(self, ref):
            try:
                yield ProviderAssetStream(asset, BytesIO(b"hello"))
            finally:
                closed.append(True)

    wrapped = GuardedProvider(
        Source(), lambda: manager.policy.require("example", "stream")
    )
    with wrapped.open_asset(asset.ref) as stream:
        manager.change("disable", {"id": "provider:example"}, "disable")
        assert stream.reader.read(5) == b"hello"
        assert not closed
        with pytest.raises(PluginManagementError):
            with wrapped.open_asset(asset.ref):
                pytest.fail("opened disabled stream")
    assert closed == [True]


def test_failed_initialization_retains_safe_observation(monkeypatch):
    from LiuXin_alpha.plugins import configuration, loading
    from LiuXin_alpha.plugins.base import Plugin

    monkeypatch.setattr(
        configuration, "config", {"disabled_plugins": set(), "enabled_plugins": set()}
    )

    class Broken(Plugin):
        name = "management-test-broken"

        def initialize(self):
            raise RuntimeError("sensitive backend details")

    assert loading.build_plugins([Broken], {}, "/missing") == []
    assert loading.loading_observations()[Broken.name] == (
        "initialization_failed",
        "RuntimeError",
    )


def test_disabled_legacy_zip_is_not_loaded(monkeypatch):
    from LiuXin_alpha.plugins import configuration, zipplugin
    from LiuXin_alpha.plugins.loading import build_plugins

    monkeypatch.setattr(
        configuration,
        "config",
        {"disabled_plugins": {"blocked"}, "enabled_plugins": set()},
    )
    monkeypatch.setattr(
        zipplugin.loader, "load", lambda path: pytest.fail("loaded disabled ZIP")
    )
    assert build_plugins([], {"blocked": "/unreadable.zip"}, "/missing") == []


def test_legacy_process_notices_external_settings_edits(monkeypatch, tmp_path):
    from LiuXin_alpha.plugins import configuration
    from LiuXin_alpha.utils.config.config_base import Config, ConfigProxy

    def settings():
        raw = Config("customize", base_path=str(tmp_path))
        raw.add_opt("enabled_plugins", default=set())
        raw.add_opt("disabled_plugins", default=set())
        return ConfigProxy(raw)

    first, second = settings(), settings()
    monkeypatch.setattr(configuration, "config", first)
    assert not configuration.name_is_disabled("changed")
    second["disabled_plugins"] = {"changed"}
    assert configuration.name_is_disabled("changed")
    second["disabled_plugins"] = set()
    assert not configuration.name_is_disabled("changed")


def test_fresh_worker_holds_then_uses_original_source_revision(
    manager, metadata_db, tmp_path, monkeypatch
):
    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: local_files,
    )
    root = tmp_path / "books"
    root.mkdir()
    (root / "book.txt").write_text("Book\n\nOriginal content.")
    original = manager.sources.configure("files", "local-files", {"root": str(root)})
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    handlers = JobHandlerRegistry()
    handlers.register(WorkflowHandler(str(metadata_db.uuid)))
    with create_core(
        database=metadata_db,
        enable_maintenance=False,
        start_jobs=False,
        plugin_manager=manager,
    ) as core:
        core._durable_jobs = service
        core.command("providers.refresh.start", {"provider_id": "files"})
        publish(service)
        core.command("plugins.disable", {"id": "provider:local-files"})
        assert JobWorker(repository=service.repository, handlers=handlers).run_once()
        held = service.repository.get_run(1)
        assert held.admission_reason and held.state.value == "queued"
        captured = json.loads(held.payload_json)["kwargs"]
        assert captured["plugin_policy_path"] == str(manager.policy.path)
        manager.sources.configure(
            "files", "local-files", {"root": str(tmp_path / "missing")}
        )
        core.command("plugins.enable", {"id": "provider:local-files"})
        # A new executor has no in-memory policy or cached source configuration.
        assert JobWorker(repository=service.repository, handlers=handlers).run_once()
        completed = service.repository.get_run(1)
        assert completed.state.value == "succeeded", completed
        assert completed.attempt_number == 1
        pinned = manager.sources.get("files", original.revision)
        assert pinned.snapshot is not None
        assert manager.sources.get("files").snapshot is None


def test_concurrent_configuration_compare_and_swap(manager):
    from concurrent.futures import ThreadPoolExecutor

    from LiuXin_alpha.plugins.management.service import PluginManager

    initial = manager.change(
        "configure",
        {
            "id": "source:books",
            "plugin": "example",
            "options": {"root": "/before"},
            "expected_revision": None,
        },
        "first",
    )

    def edit(index):
        fresh = PluginManager(manager.directory)
        try:
            return fresh.change(
                "configure",
                {
                    "id": "source:books",
                    "plugin": "example",
                    "options": {"root": f"/after-{index}"},
                    "expected_revision": initial["revision"],
                },
                f"edit-{index}",
            )["state"]
        except PluginManagementError as error:
            return error.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(edit, [1, 2]))
    assert results.count("succeeded") == 1
    assert set(results) <= {"succeeded", "configuration_conflict", "command_pending"}


def test_postgres_worker_holds(manager, pg_database, tmp_path, monkeypatch):
    """The component policy and job ledger have the same semantics with PostgreSQL."""
    database, _, _ = pg_database
    test_fresh_worker_holds_then_uses_original_source_revision(
        manager, database, tmp_path, monkeypatch
    )
