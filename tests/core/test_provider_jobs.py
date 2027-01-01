"""Provider job acceptance, pinned configuration and durable Core execution."""

import json
from dataclasses import asdict

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.workflow_delivery import WorkflowHandler, publish
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.models import JobRunState
from LiuXin_alpha.jobs.worker import JobWorker
from LiuXin_alpha.plugins.provider_builtins import local_files
from LiuXin_alpha.plugins.provider_sources import ProviderSources
from tests.core.test_workflow_delivery import delivery_service
from tests.databases.caches.test_metadata_api import metadata_db as metadata_db
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def test_refresh_and_acquire_durable_commands(metadata_db, tmp_path, monkeypatch):
    before = metadata_db.get_record_count("works")
    monkeypatch.setattr(
        "LiuXin_alpha.plugins.provider_sources.load_provider_plugin",
        lambda name: local_files,
    )
    source = tmp_path / "source"
    source.mkdir()
    data = b"One book\n\nThe original text."
    (source / "book.txt").write_bytes(data)
    sources = ProviderSources(tmp_path / "managed")
    sources.configure("files", "local-files", {"root": str(source)})
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    handlers = JobHandlerRegistry()
    with create_core(
        database=metadata_db,
        enable_maintenance=False,
        start_jobs=False,
        provider_sources_directory=str(sources.directory),
    ) as runtime:
        runtime._durable_jobs = service
        handlers.register(
            WorkflowHandler(str(metadata_db.uuid), owner=lambda: runtime)
        )
        command = CoreCommand("providers.refresh.start", {"provider_id": "files"})
        accepted = runtime.execute_command(command).result
        assert runtime.execute_command(command).result == accepted
        publish(service)
        assert len(service.repository.list_runs()) == 1
        assert JobWorker(repository=service.repository, handlers=handlers).run_once()
        run = service.repository.get_run(1)
        assert run.state is JobRunState.SUCCEEDED, run
        with sources.open("files") as provider:
            record = provider.enumerate_records().items[0]
            selected = provider.assets(record.ref).items[0]
        destination = tmp_path / "destination"
        destination.mkdir()
        store_config = runtime.library.storage.add_filesystem_store(
            "destination", destination
        )
        store = runtime.library.storage.get_store(store_config.store_uuid)
        request = CoreCommand(
            "providers.acquire.start",
            {
                "ref": asdict(selected.ref),
                "store_uuid": str(store.configuration.store_uuid),
                "destination_key": "book.txt",
                "expected_revision": selected.revision,
            },
        )
        receipt = runtime.execute_command(request).result
        assert runtime.execute_command(request).result == receipt
        sources.configure("files", "local-files", {"root": str(tmp_path / "changed")})
        publish(service)
        assert len(service.repository.list_runs()) == 2
        assert JobWorker(repository=service.repository, handlers=handlers).run_once()
        run = service.repository.get_run(2)
        assert run.state is JobRunState.SUCCEEDED, run
        assert (destination / "book.txt").read_bytes() == data
        result = json.loads(run.result_json)
        assert result["source"]["ref"] == asdict(selected.ref)
        assert metadata_db.get_record_count("works") == before


def test_provider_command_authority_is_explicit():
    from types import SimpleNamespace

    with create_core(library=SimpleNamespace(database=object())) as runtime:
        routes = {row["name"]: row for row in runtime.describe_endpoint_capabilities()}
        assert routes["providers.acquire.start"]["remote_capabilities"] == ["execute"]
        assert set(routes["providers.refresh.start"]["remote_capabilities"]) == {
            "admin",
            "execute",
        }
        previous = runtime._durable_jobs
        try:
            runtime._durable_jobs = object()
            routes = {
                row["name"]: row for row in runtime.describe_endpoint_capabilities()
            }
            assert (
                "sources are not configured"
                in routes["providers.acquire.start"]["unavailable_reason"]
            )
        finally:
            runtime._durable_jobs = previous
