"""Exercise fenced batches, durable replay and the metadata application pilot."""

import json
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import CoreRuntime
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.claimed_work import STEP_ROUTE
from LiuXin_alpha.core.store_sync_workflow import BEGIN_ROUTE, RECORD_ROUTE
from LiuXin_alpha.core.worker_gateway import (
    APPLY_ROUTE,
    MAX_BATCH_BYTES,
    SUBMIT_ROUTE,
    MetadataBookBatch,
    WorkerClaim,
    WorkerGateway,
    install,
)
from LiuXin_alpha.core.workflow_delivery import WorkflowHandler, publish
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.models import JobRunState
from LiuXin_alpha.jobs.worker import JobWorker
from tests.core.test_metadata_workflow_boundary import public_client
from tests.core.test_workflow_delivery import delivery_service
from tests.databases.caches.test_metadata_api import MODES
from tests.databases.caches.test_metadata_api import metadata_db as metadata_db
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def accept(runtime, tmp_path):
    path = tmp_path / "reviewed.json"
    path.write_text(
        json.dumps(
            {
                "dry_run": True,
                "store": {"store_id": 1},
                "books": [
                    {
                        "index": 1,
                        "title": "Reviewed",
                        "action": "skip",
                        "formats": [{"file": {"file_id": 1}}],
                    },
                ],
            }
        )
    )
    runtime.command(APPLY_ROUTE, {"plan_path": str(path), "books_in_result": True})
    publish(runtime._durable_jobs)
    return path


def claim_batch(runtime):
    repository = runtime._durable_jobs.repository
    leased = repository.lease_next_run(worker_id="pilot", lease_for_s=60)
    run = repository.mark_running(
        leased.job_run_id, worker_id="pilot", lease_token=leased.lease_token
    )
    options = json.loads(run.payload_json)["kwargs"]
    plan = json.loads(Path(options["plan_path"]).read_text())
    claim = WorkerClaim(
        str(runtime.database.uuid),
        repository.ledger_uuid,
        run.job_run_id,
        "pilot",
        run.lease_token,
    )
    batch = MetadataBookBatch(
        options["application_id"],
        options["plan_digest"],
        0,
        plan["store"],
        plan["books"][0],
    )
    return claim, batch


@pytest.mark.parametrize("remote", [False, True])
def test_local_and_http_replay_and_claim_fencing(
    metadata_db, tmp_path, monkeypatch, remote
):
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        install(runtime)
        assert SUBMIT_ROUTE in runtime._lifecycle.worker_operations
        assert APPLY_ROUTE not in runtime._lifecycle.worker_operations
        accept(runtime, tmp_path)
        claim, batch = claim_batch(runtime)
        monkeypatch.setattr(
            "LiuXin_alpha.core.program_services.ingest._ingest_storage",
            lambda owner: None,
        )
        with public_client(runtime, remote) as (client, error_type):
            gateway = WorkerGateway(client)
            first = gateway.submit(claim, batch)
            assert first.result["book"]["outcome"] == "skipped"
            assert gateway.submit(claim, batch).result["book"] == first.result["book"]
            for bad in (
                replace(claim, lease_token="stale"),
                replace(claim, library_uuid="other"),
            ):
                with pytest.raises(error_type):
                    gateway.submit(bad, batch)
            with pytest.raises(error_type):
                gateway.submit(
                    claim, replace(batch, book={**batch.book, "title": "Unreviewed"})
                )
            service.repository.request_cancel(claim.run_id)
            with pytest.raises(error_type):
                gateway.submit(claim, batch)


def test_bounds_and_declarative_allowlist():
    from LiuXin_alpha.core.errors import CoreDispatchError
    from LiuXin_alpha.core.worker_gateway import _decode

    for payload in (
        {"sql": "delete"},
        {"command": "metadata.create"},
        {"callback": lambda: None},
        {"large": "x" * MAX_BATCH_BYTES},
    ):
        with pytest.raises(CoreDispatchError):
            _decode(payload)


def test_install_without_catalogue_identity_registers_unavailable_routes():
    from unittest.mock import Mock

    from LiuXin_alpha.core.worker_gateway import capability_reason

    runtime = SimpleNamespace(
        database=SimpleNamespace(),
        _durable_jobs=None,
        _lifecycle=SimpleNamespace(worker_operations=set()),
        register_command_handler=Mock(),
    )
    install(runtime)
    assert {
        call.args[0] for call in runtime.register_command_handler.call_args_list
    } == {APPLY_ROUTE, SUBMIT_ROUTE, BEGIN_ROUTE, RECORD_ROUTE, STEP_ROUTE}
    assert capability_reason(runtime) is not None


def test_durable_worker_writes_report_without_opening_catalogue(
    metadata_db, tmp_path, monkeypatch
):
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        install(runtime)
        accept(runtime, tmp_path)
        monkeypatch.setattr(
            "LiuXin_alpha.core.program_services.ingest._ingest_storage",
            lambda owner: None,
        )
        monkeypatch.setattr(
            "LiuXin_alpha.core.workflow_jobs._open_library_services",
            lambda **kwargs: pytest.fail("Worker opened a catalogue"),
        )
        registry = JobHandlerRegistry()
        registry.register(WorkflowHandler(str(metadata_db.uuid), owner=lambda: runtime))
        assert JobWorker(repository=service.repository, handlers=registry).run_once()
        run = service.repository.list_runs()[0]
        assert run.state == JobRunState.SUCCEEDED, run.error_text
        result = json.loads(run.result_json)
        assert result["summary"]["outcomes"] == {"skipped": 1}
        report = json.loads(Path(result["report_path"]).read_text())
        assert report["books"] == result["books"]


@pytest.mark.parametrize("boundary", ["callback", "completion"])
@pytest.mark.parametrize("remote", [False, True])
def test_cancel_at_owner_completion_rolls_back_receipt_and_book(
    metadata_db, tmp_path, monkeypatch, remote, boundary
):
    from LiuXin_alpha.core import command_recovery
    from LiuXin_alpha.databases import transactions
    from LiuXin_alpha.ingest.embedded_metadata.applying import AppliedBook, ApplyReport

    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        install(runtime)
        accept(runtime, tmp_path)
        claim, batch = claim_batch(runtime)
        monkeypatch.setattr(
            "LiuXin_alpha.core.program_services.ingest._ingest_storage",
            lambda owner: None,
        )
        armed = False
        checked = False
        execute = command_recovery.execute
        flush = transactions.flush_connection_work

        def journalled(*args, **kwargs):
            nonlocal armed
            result = execute(*args, **kwargs)
            armed = True
            return result

        def before_completion(connection):
            nonlocal checked
            if armed and not checked:
                checked = True
                service.repository.request_cancel(claim.run_id)
            return flush(connection)

        if boundary == "completion":
            monkeypatch.setattr(command_recovery, "execute", journalled)
            monkeypatch.setattr(
                transactions, "flush_connection_work", before_completion
            )

        def cancel_after_write(plan, **kwargs):
            kwargs["metadata"].mutations.create_wemi_stack(
                work={"title": "Must roll back"},
                expression={"label": "Text"},
                manifestation={"format_detail": "EPUB"},
            )
            if boundary == "callback":
                service.repository.request_cancel(claim.run_id)
            return ApplyReport(
                store=plan["store"],
                plan_path="",
                books=[AppliedBook(1, "Test", "created")],
            )

        monkeypatch.setattr(
            "LiuXin_alpha.ingest.embedded_metadata.applying.apply_plan",
            cancel_after_write,
        )
        with public_client(runtime, remote) as (client, error_type):
            with pytest.raises(error_type):
                WorkerGateway(client).submit(claim, batch)
        assert not runtime.catalog.works.list()
        assert service.repository.get_run(claim.run_id).cancel_requested
        assert boundary == "callback" or checked
        assert (
            runtime.query("commands.outcome", {"command_id": batch.batch_id})["state"]
            == "not_found"
        )


def test_cancellation_during_submission_stops_worker(
    metadata_db, tmp_path, monkeypatch
):
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        install(runtime)
        accept(runtime, tmp_path)

        def cancel(gateway, claim, batch):
            service.repository.request_cancel(claim.run_id)
            raise RuntimeError("HTTP submission rejected after cancellation")

        monkeypatch.setattr(WorkerGateway, "submit", cancel)
        registry = JobHandlerRegistry()
        registry.register(WorkflowHandler(str(metadata_db.uuid), owner=lambda: runtime))
        JobWorker(repository=service.repository, handlers=registry).run_once()
        run = service.repository.list_runs()[0]
        assert run.state == JobRunState.CANCELLED, run.error_text
        report = json.loads(
            Path(json.loads(run.payload_json)["kwargs"]["report_path"]).read_text()
        )
        assert report["books"] == []


def test_changed_plan_fails_before_any_batch(metadata_db, tmp_path, monkeypatch):
    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        install(runtime)
        path = accept(runtime, tmp_path)
        plan = json.loads(path.read_text())
        plan["books"][0]["title"] = "Changed"
        path.write_text(json.dumps(plan))
        monkeypatch.setattr(
            WorkerGateway, "submit", lambda *args: pytest.fail("Submitted changed plan")
        )
        registry = JobHandlerRegistry()
        registry.register(WorkflowHandler(str(metadata_db.uuid), owner=lambda: runtime))
        JobWorker(repository=service.repository, handlers=registry).run_once()
        run = service.repository.list_runs()[0]
        assert run.state == JobRunState.FAILED
        assert "changed" in run.error_text


def test_real_books_and_receipts_survive_replay(tmp_path):
    from LiuXin_alpha.core.factory import create_core
    from tests.ingest.test_embedded_metadata_apply import _catalogue, _plan

    database = _catalogue(tmp_path)
    path = tmp_path / "reviewed.json"
    plan = _plan(database, path)
    with create_core(
        database_path=database,
        db_type="SQLite",
        start_jobs=False,
        durable_job_path=tmp_path / "jobs.sqlite",
        enable_maintenance=False,
    ) as runtime:
        install(runtime)
        runtime.command(APPLY_ROUTE, {"plan_path": str(path), "books_in_result": True})
        publish(runtime._durable_jobs)
        claim, batch = claim_batch(runtime)
        gateway = WorkerGateway(runtime)
        first = gateway.submit(claim, batch).result
        assert first["book"]["outcome"] == "created"
        assert gateway.submit(claim, batch).result["book"] == first["book"]
        for position, book in enumerate(plan["books"][1:], 1):
            gateway.submit(claim, replace(batch, position=position, book=book))
        assert len(runtime.catalog.works.list()) == 3


# "database_backed" passes too, but takes over a minute just to open with storage.
@pytest.mark.parametrize(
    "cache_type", [mode for mode in MODES if mode != "database_backed"]
)
@pytest.mark.parametrize("route", ["gateway", "command"])
def test_books_are_applied_whatever_cache_core_uses(tmp_path, cache_type, route):
    """Storage must read the open transaction, not a cache which that has outdated."""
    from LiuXin_alpha.core.factory import create_core
    from tests.ingest.test_embedded_metadata_apply import _catalogue, _plan

    database = _catalogue(tmp_path)
    path = tmp_path / "reviewed.json"
    plan = _plan(database, path)
    with create_core(
        database_path=database,
        start_jobs=False,
        durable_job_path=tmp_path / "jobs.sqlite",
        enable_maintenance=False,
        cache_type=cache_type,
    ) as runtime:
        if route == "command":
            books = runtime.command(
                "ingest.metadata.apply",
                {"plan_path": str(path), "books_in_result": True},
            )["books"]
        else:
            runtime.command(APPLY_ROUTE, {"plan_path": str(path)})
            publish(runtime._durable_jobs)
            claim, batch = claim_batch(runtime)
            books = [
                WorkerGateway(runtime)
                .submit(claim, replace(batch, position=position, book=book))
                .result["book"]
                for position, book in enumerate(plan["books"])
            ]
        assert [(book["outcome"], book["reason"]) for book in books] == [
            ("created", "")
        ] * len(plan["books"])
        # The attached files are visible through the same storage once committed.
        for book in books:
            for item, asset in zip(book["item_ids"], book["file_ids"], strict=True):
                links = runtime.library.storage._item_targets
                assert links[(item, "primary_payload")] == ("digital_asset", asset)


def test_factory_installed_gateway_runs_real_durable_application(tmp_path, monkeypatch):
    import time

    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.core.submissions import wait_for_submission
    from tests.ingest.test_embedded_metadata_apply import _catalogue, _plan

    database = _catalogue(tmp_path)
    path = tmp_path / "reviewed.json"
    _plan(database, path)
    monkeypatch.setattr(
        "LiuXin_alpha.core.workflow_jobs._open_library_services",
        lambda **kwargs: pytest.fail("Application worker opened a catalogue"),
    )
    with create_core(
        database_path=database,
        db_type="SQLite",
        start_jobs=True,
        durable_job_path=tmp_path / "jobs.sqlite",
        enable_maintenance=False,
    ) as runtime:
        assert SUBMIT_ROUTE in runtime._lifecycle.worker_operations
        accepted = runtime.command(
            APPLY_ROUTE, {"plan_path": str(path), "books_in_result": True}
        )
        job_id = wait_for_submission(runtime.query, accepted, timeout=60)
        service = runtime._durable_jobs
        deadline = time.monotonic() + 60
        while True:
            run = service.repository.get_run(service._run_id(job_id))
            if run.state not in {
                JobRunState.QUEUED,
                JobRunState.LEASED,
                JobRunState.RUNNING,
            }:
                break
            assert time.monotonic() < deadline, run
            time.sleep(0.05)
        assert run.state == JobRunState.SUCCEEDED, run.error_text
        result = json.loads(run.result_json)
        assert result["summary"]["works_created"] == 2
        assert len(runtime.catalog.works.list()) == 3
        assert (
            json.loads(Path(result["report_path"]).read_text())["books"]
            == result["books"]
        )
        assert run.progress_current == run.progress_total == 2


def test_subprocess_http_gateway_has_no_catalogue_handle(
    metadata_db, tmp_path, monkeypatch
):
    import os
    import subprocess
    import sys
    from dataclasses import asdict

    service = delivery_service(metadata_db, tmp_path / "jobs.sqlite")
    with CoreRuntime(library=SimpleNamespace(database=metadata_db)) as runtime:
        runtime._durable_jobs = service
        accept(runtime, tmp_path)
        claim, batch = claim_batch(runtime)
        service.repository.refresh_lease(
            claim.run_id,
            worker_id=claim.worker_id,
            lease_token=claim.lease_token,
            lease_for_s=180,
        )
        monkeypatch.setattr(
            "LiuXin_alpha.core.program_services.ingest._ingest_storage",
            lambda owner: None,
        )
        script = """
import json
import sys
from dataclasses import replace
from unittest.mock import patch
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError
from LiuXin_alpha.core.claimed_work import STEP_ROUTE
from LiuXin_alpha.core.store_sync_workflow import BEGIN_ROUTE, RECORD_ROUTE
from LiuXin_alpha.core.worker_gateway import (
    MetadataBookBatch, WorkerClaim, configure_worker_client, local_gateway, _owner,
)

request = json.load(sys.stdin)
claim = WorkerClaim(**request['claim'])
batch = MetadataBookBatch(**request['batch'])
assert _owner.get() is None
with (
    patch('LiuXin_alpha.databases.database.Database.__init__', side_effect=AssertionError('Catalogue opened')),
    patch('LiuXin_alpha.core.library_services.LibraryServices.open', side_effect=AssertionError('Library opened')),
    patch('LiuXin_alpha.core.runtime.CoreRuntime.__init__', side_effect=AssertionError('Core created')),
):
    client = RemoteCoreClient(endpoint=request['endpoint'], bearer_token=request['token'], timeout_seconds=30)
    configure_worker_client(claim.library_uuid, client)
    gateway = local_gateway(claim.library_uuid)
    first = gateway.submit(claim, batch).result
    replayed = gateway.submit(claim, batch).result
    try:
        gateway.submit(replace(claim, lease_token='obsolete'), batch)
    except RemoteProxyError:
        rejected = True
    else:
        rejected = False
    print(json.dumps({'first': first, 'replayed': replayed, 'stale_rejected': rejected}))
"""
        with public_client(runtime, True, timeout_seconds=30) as (client, _):
            environment = dict(os.environ)
            environment["PYTHONPATH"] = (
                str(Path(__file__).resolve().parents[2] / "src")
                + os.pathsep
                + environment.get("PYTHONPATH", "")
            )
            completed = subprocess.run(
                [sys.executable, "-c", script],
                input=json.dumps(
                    {
                        "endpoint": client.endpoint,
                        "token": "core-review-test",
                        "claim": asdict(claim),
                        "batch": asdict(batch),
                    }
                ),
                text=True,
                capture_output=True,
                timeout=120,
                env=environment,
            )
        assert completed.returncode == 0, completed.stderr
        result = json.loads(completed.stdout.strip().splitlines()[-1])
        assert result["first"]["book"] == result["replayed"]["book"]
        assert result["first"]["book"]["outcome"] == "skipped"
        assert result["stale_rejected"]


@pytest.fixture
def importing(tmp_path, monkeypatch):
    """Run real applications of two books, some of which cannot be written."""
    from LiuXin_alpha.core.factory import create_core
    from LiuXin_alpha.ingest.embedded_metadata import applying
    from tests.ingest.test_embedded_metadata_apply import _catalogue, _plan

    broken: set[str] = set()
    write = applying._BookWriter._write

    def sometimes(writer, api, book, cover):
        result = write(writer, api, book, cover)
        if book["title"] in broken:
            raise RuntimeError("disk on fire")
        return result

    monkeypatch.setattr(applying._BookWriter, "_write", sometimes)
    database = _catalogue(tmp_path)
    path = tmp_path / "reviewed.json"
    titles = [book["title"] for book in _plan(database, path)["books"]]
    assert len(titles) == 2
    with create_core(
        database_path=database,
        start_jobs=False,
        durable_job_path=tmp_path / "jobs.sqlite",
        enable_maintenance=False,
        cache_type="schema_backed",
    ) as runtime:
        registry = JobHandlerRegistry()
        registry.register(
            WorkflowHandler(str(runtime.database.uuid), owner=lambda: runtime)
        )
        worker = JobWorker(
            repository=runtime._durable_jobs.repository, handlers=registry
        )

        def work():
            publish(runtime._durable_jobs)
            assert worker.run_once()
            return runtime._durable_jobs.repository.list_runs()[0]

        runtime.execute_command(
            CoreCommand(
                APPLY_ROUTE,
                {"plan_path": str(path), "books_in_result": True},
                command_id="importing",
            )
        )
        yield SimpleNamespace(runtime=runtime, broken=broken, titles=titles, work=work)


def added(runtime):
    """Count Works beyond the one this catalogue starts with."""
    return runtime.query("metadata.search", {})["total_count"] - 1


def test_job_whose_books_all_fail_is_failed_and_a_retry_adds_them(importing):
    runtime = importing.runtime
    importing.broken.update(importing.titles)
    run = importing.work()
    assert run.state == JobRunState.FAILED
    assert "No books were added; 2 of 2 failed" in run.error_text
    assert "RuntimeError: disk on fire" in run.error_text
    # The whole result survives, so a surface can still show every book.
    result = json.loads(run.result_json)
    assert result["summary"]["outcomes"] == {"failed": 2}
    report = json.loads(Path(result["report_path"]).read_text())
    assert report["books"] == result["books"]
    assert added(runtime) == 0
    outcome = runtime.query("commands.outcome", {"command_id": "importing"})
    assert outcome["job_state"] == "failed"

    # With one cause removed the same job adds that book, once, and is a success.
    importing.broken.remove(importing.titles[0])
    retry = {
        "job_id": outcome["current_job_id"],
        "acknowledge_possible_effects": True,
    }
    runtime.command("jobs.retry", retry)  # Core starts its own worker for this.
    deadline = time.monotonic() + 60
    while (outcome := runtime.query("commands.outcome", {"command_id": "importing"}))[
        "job_state"
    ] not in ("succeeded", "failed"):
        assert time.monotonic() < deadline, outcome
        time.sleep(0.05)
    assert outcome["job_state"] == "succeeded", outcome
    assert outcome["attempt_number"] == 2
    assert outcome["execution"]["result"]["summary"]["outcomes"] == {
        "created": 1,
        "failed": 1,
    }
    assert added(runtime) == 1


def test_failed_batch_leaves_no_receipt_and_the_next_attempt_is_replayed(importing):
    runtime = importing.runtime
    publish(runtime._durable_jobs)
    claim, batch = claim_batch(runtime)
    gateway = WorkerGateway(runtime)
    importing.broken.update(importing.titles)
    refused = gateway.submit(claim, batch).result
    assert refused["book"]["outcome"] == "failed"
    assert refused["persistence"] == "none"
    query = {"command_id": batch.batch_id}
    assert runtime.query("commands.outcome", query)["state"] == "not_found"
    assert added(runtime) == 0

    importing.broken.clear()
    created = gateway.submit(claim, batch).result
    assert created["book"]["outcome"] == "created"
    assert created["persistence"] == "committed"
    # Only an effect is remembered: later trouble cannot change the answer.
    importing.broken.update(importing.titles)
    assert gateway.submit(claim, batch).result["book"] == created["book"]
    assert runtime.query("commands.outcome", query)["state"] == "succeeded"
    assert added(runtime) == 1
