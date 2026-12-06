"""Durable admission captures declared host values and the selected plugin profile."""

import json
from contextlib import contextmanager

import pytest
from liuxin_alpha_plugins.preferences import PluginPreferencesClient, PreferenceScope
from liuxin_alpha_plugins.preferences.schema import PreferenceDeclaration
from liuxin_alpha_plugins.providers.plugin import ProviderPlugin

from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.workflow_delivery import WorkflowHandler, publish
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.worker import JobWorker
from tests.core.test_native_metadata_postgres_live import pg_database as pg_database
from tests.core.test_workflow_delivery import delivery_service
from tests.databases.caches.test_metadata_api import (  # noqa: F401
    metadata_db as metadata_db,
)
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def settings_declaration():
    return PreferenceDeclaration(
        "provider:example",
        {
            "root": {"type": "string", "required": True},
            "language": {"type": "string", "application_default": "language"},
        },
        application_keys=("language",),
    )


def test_queued_and_retried_worker_keeps_original_settings(
    manager, metadata_db, tmp_path, monkeypatch
):
    seen = []

    @contextmanager
    def unused(*args):
        raise AssertionError("factory used by refresh")
        yield

    def refresh(pid, options, destination, check, settings):
        seen.append(settings.snapshot().document())
        assert settings.get("root") == "/original"
        assert settings.application == {"language": "en"}
        assert not settings.durable_writes
        if len(seen) == 1:
            raise OSError("transient source failure")
        destination.write_bytes(b"fixture snapshot")
        return "fixture-revision"

    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: ProviderPlugin("example", unused, context_refresh=refresh),
    )
    application = {"language": "en"}
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    handlers = JobHandlerRegistry()
    handlers.register(WorkflowHandler(str(metadata_db.uuid)))
    with create_core(
        database=metadata_db,
        preferences=application,
        enable_maintenance=False,
        start_jobs=False,
        plugin_manager=manager,
        plugin_preference_declarations=(settings_declaration(),),
    ) as core:
        core._durable_jobs = service
        bound = PluginPreferencesClient(
            core, PreferenceScope("provider:example", "books")
        )
        bound.update({"root": "/original"})
        bound.refresh()
        core.command("providers.refresh.start", {"provider_id": "books"})
        publish(service)
        saved = json.loads(service.repository.get_run(1).payload_json)
        assert saved["kwargs"]["plugin_preferences"]["application"] == {
            "language": "en"
        }
        application["language"] = "de"
        bound.refresh()
        bound.create_profile("later", {"root": "/later"})
        bound.select_profile("later", expected_revision=None)
        run_id = 1
        for expected in ("failed", "succeeded"):
            assert JobWorker(
                repository=service.repository, handlers=handlers
            ).run_once()
            run = service.repository.get_run(run_id)
            assert run.state.value == expected, run
            if expected == "failed":
                successor = service.repository.retry_run(
                    run_id,
                    request_key="retry-original",
                    acknowledge_possible_effects=True,
                )
                run_id = successor.job_run_id
        assert seen[0] == seen[1]
        assert manager.sources.get("books").options["root"] == "/later"


def test_submission_rejects_application_capture_race(
    manager, metadata_db, tmp_path, monkeypatch
):
    application = {"language": "en"}
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    manager.sources.configure("books", "example", {"root": "/books"})
    with create_core(
        database=metadata_db,
        preferences=application,
        enable_maintenance=False,
        start_jobs=False,
        plugin_manager=manager,
        plugin_preference_declarations=(settings_declaration(),),
    ) as core:
        core._durable_jobs = service
        capture = core.plugin_preferences.capture_provider

        def racing(config):
            snapshot = capture(config)
            application["language"] = "fr"
            return snapshot

        monkeypatch.setattr(core.plugin_preferences, "capture_provider", racing)
        with pytest.raises(CoreError) as error:
            core.command("providers.refresh.start", {"provider_id": "books"})
        assert error.value.code == "configuration_conflict"
        publish(service)
        assert not service.repository.list_runs()


def test_postgres_queued_and_retried_settings(
    manager, pg_database, tmp_path, monkeypatch
):
    database, _, _ = pg_database
    test_queued_and_retried_worker_keeps_original_settings(
        manager, database, tmp_path, monkeypatch
    )
