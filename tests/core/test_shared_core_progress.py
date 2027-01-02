"""One Core shared by many threads stays responsive, bounded and closable."""

import sqlite3
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from shutil import copyfile
from types import SimpleNamespace
from uuid import uuid4

import pytest

from LiuXin_alpha.core import CoreHttpDaemon, CoreQuery, execution_bounds, job_waits
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.dispatch import OutsideLock
from LiuXin_alpha.core.errors import CoreDispatchError, CoreShutdownError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.ownership import CatalogueOwnership
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError
from LiuXin_alpha.core.worker_gateway import local_gateway, worker_owner
from LiuXin_alpha.jobs.models import JobDefinition
from tests.core.test_native_metadata_completion import result
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def options(path, **changes):
    return {
        "database_path": str(path),
        "enable_storage_manager": False,
        "enable_maintenance": False,
        "repair_bootstrap_rows": False,
        "cache_type": "schema_backed",
        "start_jobs": False,
        **changes,
    }


@pytest.fixture
def catalogue(metadata_template, tmp_path):
    path = tmp_path / "catalogue.sqlite"
    copyfile(metadata_template, path)
    return path


@pytest.fixture
def core(catalogue):
    with create_core(**options(catalogue)) as runtime:
        yield runtime


def queued_job(runtime):
    """Accept work which nothing will run, like a job queued behind a stopped worker."""
    service = runtime.durable_jobs
    run = service.repository.submit_job(
        JobDefinition(job_kind="test.never-run", job_name="queued", payload_json="{}"),
        request_key=uuid4().hex,
    )
    return service._job_id(run.job_run_id)


def held_query(runtime, name="test.held", **registration):
    """Register a handler which stays inside dispatch until it is released."""
    entered, release = threading.Event(), threading.Event()

    def handler(owner, query):
        entered.set()
        assert release.wait(20)
        return "done"

    runtime.register_query_handler(name, handler, **registration)
    return entered, release


@pytest.mark.parametrize("route", ["jobs.wait", "jobs.result"])
def test_unlimited_wait_on_a_queued_job_cannot_hold_core_open(catalogue, route):
    runtime = create_core(**options(catalogue))
    job_id = queued_job(runtime)
    with ThreadPoolExecutor(1) as pool:
        waiter = pool.submit(runtime.query, route, {"job_id": job_id})
        time.sleep(0.4)
        assert not waiter.done()
        assert runtime.shutdown(timeout_seconds=10) == 0
        if route == "jobs.wait":
            assert waiter.result(5)["job"]["state"] == "pending"
        else:
            with pytest.raises(Exception) as ended:
                waiter.result(5)
            assert ended.value.code == "core_shutdown"
    with CatalogueOwnership(database_path=catalogue):
        pass


@pytest.fixture
def server(core):
    daemon = CoreHttpDaemon(core, policy=CoreTransportPolicy.trusted("token"))
    daemon.start()
    try:
        yield lambda seconds: RemoteCoreClient(
            endpoint=daemon.base_url, bearer_token="token", timeout_seconds=seconds
        )
    finally:
        daemon.stop()


def test_abandoned_http_waits_leave_capacity_for_other_clients(core, server):
    job_id = queued_job(core)

    def abandon(_):
        with pytest.raises(RemoteProxyError):
            server(0.5)._send_query(CoreQuery("jobs.wait", {"job_id": job_id}))

    # Only half the application slots can wait; the rest are answered immediately.
    with ThreadPoolExecutor(6) as pool:
        list(pool.map(abandon, range(6)))
    assert server(5).query("metadata.search", {})["total_count"] == 0
    started = time.monotonic()
    state = server(5)._send_query(CoreQuery("jobs.wait", {"job_id": job_id})).result
    assert state["job"]["state"] == "pending"
    assert time.monotonic() - started < job_waits.REMOTE_WAIT_S / 2


def test_abandoned_http_waits_end_by_themselves(core, server, monkeypatch):
    monkeypatch.setattr("LiuXin_alpha.core.transport.http.REMOTE_WAIT_S", 0.5)
    with pytest.raises(RemoteProxyError):
        server(0.1)._send_query(
            CoreQuery("jobs.result", {"job_id": queued_job(core), "timeout_s": None})
        )
    deadline = time.monotonic() + 5
    while core._lifecycle.active and time.monotonic() < deadline:
        time.sleep(0.05)
    assert core._lifecycle.active == 0


@pytest.mark.parametrize("route", ["jobs.wait", "jobs.result"])
def test_remote_wait_outlasts_its_http_timeout(core, server, route):
    job_id = queued_job(core)
    with ThreadPoolExecutor(1) as pool:
        waiter = pool.submit(
            server(2).query, route, {"job_id": job_id, "timeout_s": None}
        )
        # Each round trip has to fit in what the server leaves of the client's two
        # seconds, which must be enough on a busy machine too.
        time.sleep(4)
        assert not waiter.done()
        assert core.command("jobs.cancel", {"job_id": job_id})["cancelled"]
        answer = waiter.result(15)
    if route == "jobs.wait":
        assert answer["job"]["state"] == "cancelled"
    else:
        assert answer["execution"]["ok"] is False


def test_remote_wait_keeps_the_callers_own_timeout(core, server):
    job_id = queued_job(core)
    started = time.monotonic()
    waited = server(5).query("jobs.wait", {"job_id": job_id, "timeout_s": 0.5})
    assert waited["job"]["state"] == "pending"
    assert 0.4 < time.monotonic() - started < 3


def test_callers_queue_for_dispatch_while_core_is_busy(core):
    entered, release = held_query(core)
    with ThreadPoolExecutor(48) as pool:
        first = pool.submit(core.query, "test.held")
        assert entered.wait(5)
        others = [pool.submit(core.query, "health") for _ in range(47)]
        time.sleep(0.3)
        release.set()
        assert first.result(10) == "done"
        assert all(other.result(20)["core_uuid"] == core.core_uuid for other in others)


def test_full_queue_is_still_bounded(core, monkeypatch):
    monkeypatch.setattr(execution_bounds, "QUEUE_SECONDS", 0.1)
    slots = [core._dispatch_slots.acquire() for _ in range(32)]
    try:
        with pytest.raises(CoreDispatchError) as refused:
            core.query("health")
        assert refused.value.code == "busy"
        # Observing jobs must stay possible, or nobody could see the queue drain.
        job = core.query("jobs.wait", {"job_id": queued_job(core), "timeout_s": 0})
        assert job["job"]["state"] == "pending"
    finally:
        for _ in slots:
            core._dispatch_slots.release()


def test_running_operation_may_finish_its_nested_calls_during_shutdown(catalogue):
    runtime = create_core(**options(catalogue))
    entered, release = threading.Event(), threading.Event()

    def outer(owner, command):
        entered.set()
        assert release.wait(20)
        return owner.query("health")["core_uuid"]

    runtime.register_command_handler("test.outer", outer)
    with ThreadPoolExecutor(1) as pool:
        running = pool.submit(runtime.command, "test.outer")
        assert entered.wait(5)
        with pytest.raises(CoreShutdownError):
            runtime.shutdown(timeout_seconds=0)
        with pytest.raises(CoreShutdownError):
            runtime.query("health")  # New work is still refused.
        release.set()
        assert running.result(10) == runtime.core_uuid
    assert runtime.shutdown() == 0


def test_shutdown_from_inside_an_operation_does_not_wait_for_itself(catalogue):
    runtime = create_core(**options(catalogue))
    runtime.register_command_handler("test.stop", lambda owner, _: owner.shutdown())
    started = time.monotonic()
    with pytest.raises(Exception) as draining:
        runtime.command("test.stop")
    assert draining.value.code == "shutdown_timeout"
    assert time.monotonic() - started < 5
    assert runtime.shutdown() == 0


class Source:
    """Record overlap between calls into one configured provider."""

    def __init__(self):
        self.entered, self.release = threading.Event(), threading.Event()
        self.guard, self.active, self.most = threading.Lock(), 0, 0

    def search(self, *args, **kwargs):
        with self.guard:
            self.active += 1
            self.most = max(self.most, self.active)
        self.entered.set()
        assert self.release.wait(20)
        with self.guard:
            self.active -= 1
        return {"items": []}


def test_slow_provider_delays_only_its_own_callers(core, monkeypatch):
    source = Source()
    monkeypatch.setattr(type(core), "providers", property(lambda owner: source))
    core._provider_locks["slow"] = threading.Lock()
    request = {"provider_id": "slow", "query": "text"}
    with ThreadPoolExecutor(2) as pool:
        calls = [pool.submit(core.query, "providers.search", request) for _ in "ab"]
        assert source.entered.wait(5)
        started = time.monotonic()
        assert core.query("metadata.search", {})["total_count"] == 0
        assert time.monotonic() - started < 5
        assert not any(call.done() for call in calls)
        source.release.set()
        assert [call.result(10) for call in calls] == [{"items": []}] * 2
    assert source.most == 1  # Adapters rely on Core not overlapping their calls.


def test_work_outside_the_lock_is_drained_and_reports_its_errors(catalogue):
    runtime = create_core(**options(catalogue))
    entered, release = threading.Event(), threading.Event()

    def slow():
        entered.set()
        assert release.wait(20)
        raise CoreDispatchError("Store went away", code="acquisition_unavailable")

    runtime.register_query_handler("test.slow", lambda owner, q: OutsideLock(slow))
    with ThreadPoolExecutor(1) as pool:
        reading = pool.submit(runtime.query, "test.slow")
        assert entered.wait(5)
        assert runtime.query("health")["core_uuid"] == runtime.core_uuid
        with pytest.raises(CoreShutdownError):
            runtime.shutdown(timeout_seconds=0.1)
        release.set()
        with pytest.raises(Exception) as failed:
            reading.result(10)
        assert failed.value.code == "acquisition_unavailable"
    assert runtime.shutdown() == 0


@pytest.mark.parametrize("shared", [True, False])
def test_only_stores_which_allow_it_are_read_outside_the_lock(core, shared):
    from LiuXin_alpha.core.acquisition_ranges import shares_reads, store_reader

    claim = SimpleNamespace(thread_safe=True, concurrent_reads=shared)
    store = SimpleNamespace(capabilities=SimpleNamespace(concurrency=claim))
    manager = SimpleNamespace(get_store=lambda identity: store)
    assert shares_reads(manager, "store") is shared
    pending = store_reader(core, lambda: b"bytes", shared=shared)
    assert isinstance(pending, OutsideLock) is shared
    assert (pending.work() if shared else pending) == b"bytes"


def test_slow_read_from_a_real_store_does_not_block_clients(
    catalogue, tmp_path, monkeypatch
):
    root = tmp_path / "books"
    root.mkdir()
    entered, release = threading.Event(), threading.Event()
    with create_core(**options(catalogue, enable_storage_manager=True)) as runtime:
        manager = runtime.library.storage
        store = manager.add_store("Books", "filesystem", root)
        stored = runtime.command(
            "storage.file.put",
            {"content_base64": "Ym9vaw==", "store_uuid": str(store.store_uuid)},
        )
        original = type(manager).get

        def slow(self, *args, **kwargs):
            entered.set()
            assert release.wait(20)
            return original(self, *args, **kwargs)

        monkeypatch.setattr(type(manager), "get", slow)
        request = {"asset_id": stored["asset"]["digital_asset_id"]}
        with ThreadPoolExecutor(1) as pool:
            reading = pool.submit(runtime.query, "storage.file.read", request)
            try:
                assert entered.wait(10)
                started = time.monotonic()
                assert runtime.query("metadata.search", {})["total_count"] == 0
                assert time.monotonic() - started < 5
                assert not reading.done()
            finally:
                release.set()
            assert reading.result(10)["content"]["base64"] == "Ym9vaw=="


def test_worker_store_startup_does_not_block_clients(catalogue, monkeypatch):
    from LiuXin_alpha.core.library_services import LibraryServices

    entered, release = threading.Event(), threading.Event()
    original = LibraryServices.bootstrap_storage

    def slow(self, **policy):
        entered.set()
        assert release.wait(20)
        return original(self, **policy)

    monkeypatch.setattr(LibraryServices, "bootstrap_storage", slow)
    with create_core(**options(catalogue, enable_storage_manager=True)) as runtime:

        def work():
            with runtime.durable_jobs._open_library() as services:
                return services.database.storage_bootstrap_report.ok

        with ThreadPoolExecutor(1) as pool:
            worker = pool.submit(work)
            assert entered.wait(20)
            assert runtime.query("metadata.search", {})["total_count"] == 0
            release.set()
            assert worker.result(20)


def test_copied_catalogue_does_not_capture_another_cores_worker(
    core, catalogue, tmp_path
):
    copy = tmp_path / "copy.sqlite"
    with closing(sqlite3.connect(catalogue)) as source:
        with closing(sqlite3.connect(copy)) as target:
            source.backup(target)
    library = str(core.database.uuid)
    with create_core(**options(copy)) as other:
        assert str(other.database.uuid) == library
        with worker_owner(core.durable_jobs.owner()):
            assert local_gateway(library)._client is core
        with worker_owner(other.durable_jobs.owner()):
            assert local_gateway(library)._client is other
    with worker_owner(core.durable_jobs.owner()):
        assert local_gateway(library)._client is core
    with pytest.raises(CoreDispatchError):
        local_gateway(library)


def test_preference_results_are_detached_from_the_live_store(catalogue):
    live = {"nested": {"a": 1}}
    with create_core(**options(catalogue, preferences={"view": live})) as runtime:
        query = runtime._query_handlers["preferences.get"].handler
        found = query(
            runtime,
            CoreQuery("preferences.get", {"scope": "application", "key": "view"}),
        )["value"]
        assert found == live
        assert found is not live and found["nested"] is not live["nested"]


def test_owner_publishes_worker_commits_but_not_worker_reads(core, monkeypatch):
    published = []
    original = core.services.reconcile
    monkeypatch.setattr(
        core.services,
        "reconcile",
        lambda receipt: published.append(receipt) or original(receipt),
    )
    result(core, "metadata.create", data={"title": "Before"})
    with core.durable_jobs._open_library() as services:
        with services.database.lock:
            pass
        published.clear()
        for _ in range(3):
            with services.database.lock:
                services.database.get_row_from_id("works", 1)
        assert not published
        with services.database.macros.transaction():
            services.database.macros.insert_row("works", {"work_title": "Worker"})
        assert published
        assert core.query("metadata.search", {})["total_count"] == 2


def test_failed_publication_is_repeated(core, monkeypatch):
    original = core.services.reconcile
    attempts = []

    def flaky(receipt):
        attempts.append(receipt)
        if len(attempts) == 1:
            raise RuntimeError("cache unavailable")
        return original(receipt)

    core._catalogue_owner._published_version = None
    monkeypatch.setattr(core.services, "reconcile", flaky)
    with core.durable_jobs._open_library() as services:
        with pytest.raises(RuntimeError, match="cache unavailable"):
            with services.database.lock:
                pass
        with services.database.lock:
            pass
    assert len(attempts) == 2
