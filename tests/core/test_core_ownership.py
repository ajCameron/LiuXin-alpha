"""Catalogue exclusion, owner lifecycle and independently attached clients."""

import json
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from shutil import copyfile
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import CoreRuntime, owner_host
from LiuXin_alpha.core.connections import resolve_database_connection
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.owner_host import (
    OwnerSessions,
    child_environment,
    connect_or_start,
    discovery_path,
)
from LiuXin_alpha.core.ownership import (
    CatalogueOwnedError,
    CatalogueOwnership,
    owned_worker_library,
)
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from tests.core.test_native_metadata_completion import result
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


def test_file_owner_excludes_aliases_and_releases(tmp_path):
    path = tmp_path / "catalogue.sqlite"
    path.touch()
    with CatalogueOwnership(database_path=path):
        with pytest.raises(CatalogueOwnedError):
            CatalogueOwnership(database_path=path, db_type="APSW")
        alias = tmp_path / "alias.sqlite"
        try:
            alias.symlink_to(path)
        except OSError:
            pass
        else:
            with pytest.raises(CatalogueOwnedError):
                CatalogueOwnership(database_path=alias)
    with CatalogueOwnership(database_path=path):
        assert path.with_name(path.name + ".core.lock").exists()
    alias = tmp_path / "hard.sqlite"
    alias.hardlink_to(path)
    with pytest.raises(ValueError, match="hard links"):
        CatalogueOwnership(database_path=alias)


def test_process_crash_releases_file_owner(tmp_path):
    path = tmp_path / "catalogue.sqlite"
    script = """import sys
from LiuXin_alpha.core.ownership import CatalogueOwnership
owner = CatalogueOwnership(database_path=sys.argv[1])
print('ready', flush=True)
sys.stdin.read()
"""
    child = subprocess.Popen(
        [sys.executable, "-u", "-c", script, str(path)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
        env=child_environment(),
    )
    try:
        assert child.stdout.readline().strip() == "ready"
        with pytest.raises(CatalogueOwnedError):
            CatalogueOwnership(database_path=path)
        child.kill()
        child.wait(timeout=10)
        with CatalogueOwnership(database_path=path):
            pass
    finally:
        if child.poll() is None:
            child.kill()
            child.wait(timeout=10)
        child.stdin.close()
        child.stdout.close()


def test_leases_expire_and_idle_shutdown_is_atomic():
    now = [0.0]
    state = OwnerSessions("owner", "options", clock=lambda: now[0])
    payload = {
        "action": "attach",
        "lease": "a" * 32,
        "instance": "owner",
        "fingerprint": "options",
        "protocol": 1,
    }
    state.session(payload)
    now[0] = 29
    assert not state.should_stop(busy=False)
    state.session({**payload, "action": "heartbeat"})
    now[0] = 60
    assert not state.should_stop(busy=False)
    now[0] = 359
    assert not state.should_stop(busy=False)
    assert not state.should_stop(busy=True)
    now[0] = 400
    assert not state.should_stop(busy=False)
    now[0] = 700
    assert state.should_stop(busy=False)
    with pytest.raises(ValueError, match="stopping"):
        state.session(payload)


@pytest.fixture
def catalogue(metadata_template, tmp_path):
    path = tmp_path / "catalogue.sqlite"
    copyfile(metadata_template, path)
    return path


def options(path):
    return dict(
        database_path=str(path),
        db_type="SQLite",
        enable_storage_manager=False,
        enable_maintenance=False,
        repair_bootstrap_rows=False,
        cache_type="schema_backed",
    )


def test_factory_and_direct_runtime_enforce_same_owner(catalogue):
    with create_core(**options(catalogue), start_jobs=False) as runtime:
        with pytest.raises(CatalogueOwnedError):
            create_core(**options(catalogue), start_jobs=False)
        with pytest.raises(CatalogueOwnedError):
            CoreRuntime(library=SimpleNamespace(database=runtime.database))
        result(runtime, "metadata.create", data={"title": "Still writable"})
    with create_core(**options(catalogue), start_jobs=False) as reopened:
        assert reopened.query("metadata.search", {})["total_count"] == 1


def test_worker_commit_updates_owner_cache_before_next_client(catalogue):
    with create_core(**options(catalogue), start_jobs=False) as runtime:
        assert runtime.query("metadata.search", {})["total_count"] == 0
        done, release = threading.Event(), threading.Event()
        failures = []

        def worker():
            try:
                with owned_worker_library(
                    runtime._catalogue_owner, **options(catalogue)
                ) as services:
                    services.core_services.metadata.works.create(
                        {"title": "From worker"}
                    )
                    done.set()
                    assert release.wait(10)
            except BaseException as exc:
                failures.append(exc)
                done.set()

        thread = threading.Thread(target=worker)
        thread.start()
        try:
            # Opening a complete worker graph on native Windows can exceed
            # twenty seconds under concurrent acceptance-test disk load.
            assert done.wait(60)
            if failures:
                raise failures[0]
            assert runtime.query("metadata.search", {})["total_count"] == 1
        finally:
            release.set()
            thread.join(20)
        assert not thread.is_alive()
        assert not failures


def test_startup_failure_releases_exclusion(catalogue, monkeypatch):
    from LiuXin_alpha.core.library_services import LibraryServices

    with monkeypatch.context() as scoped:

        def fail(**kwargs):
            raise RuntimeError("injected startup failure")

        scoped.setattr(LibraryServices, "open", fail)
        with pytest.raises(RuntimeError, match="injected"):
            create_core(**options(catalogue))
    with CatalogueOwnership(database_path=catalogue):
        pass


def test_detached_owner_serves_two_clients_and_separate_process(
    catalogue, tmp_path, monkeypatch
):
    directory = tmp_path / "discovery"
    monkeypatch.setenv("LIUXIN_CORE_RUNTIME_DIR", str(directory))
    clients = []
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            clients = list(
                pool.map(lambda _: connect_or_start(**options(catalogue)), range(2))
            )
        first, second = clients
        assert (
            first.query("owner.info")["instance"]
            == second.query("owner.info")["instance"]
        )
        result(first, "metadata.create", data={"title": "First client"})
        assert second.query("metadata.search", {})["total_count"] == 1
        # Exercise discovery and attachment from a genuinely separate client process.
        script = """import json, sys
from LiuXin_alpha.core.owner_host import connect_or_start
client = connect_or_start(**json.loads(sys.stdin.read()))
try:
    print(json.dumps({'instance': client.query('owner.info')['instance'], 'count': client.query('metadata.search', {})['total_count']}))
finally:
    client.close()
"""
        check = subprocess.run(
            [sys.executable, "-c", script],
            input=json.dumps(options(catalogue)),
            text=True,
            capture_output=True,
            timeout=30,
            check=True,
            env=child_environment(),
        )
        answer = json.loads(check.stdout.splitlines()[-1])
        assert answer == {"instance": first.query("owner.info")["instance"], "count": 1}
        first.close()
        assert second.query("metadata.search", {})["total_count"] == 1
        with pytest.raises(ValueError, match="in use.*other settings"):
            connect_or_start(
                **options(catalogue),
                cache_allow_database_fallback=False,
                startup_timeout=5,
            )
        second.command("shutdown", {})
    finally:
        for client in clients:
            try:
                client.command("shutdown", {})
            except Exception:
                pass
            client.close()
    path = discovery_path(
        resolve_database_connection(database_path=catalogue, db_type="SQLite")
    )
    deadline = time.monotonic() + 10
    while path.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not path.exists()
    with CatalogueOwnership(database_path=catalogue):
        pass


def test_shutdown_waits_for_worker_graph_and_retains_exclusion(catalogue):
    entered, release, closed = threading.Event(), threading.Event(), threading.Event()
    failures = []
    runtime = create_core(**options(catalogue), start_jobs=False)

    def work():
        try:
            with owned_worker_library(runtime._catalogue_owner, **options(catalogue)):
                entered.set()
                assert release.wait(30)
        except BaseException as exc:
            failures.append(exc)
            entered.set()

    def stop():
        try:
            runtime.shutdown()
        except BaseException as exc:
            failures.append(exc)
        finally:
            closed.set()

    worker = threading.Thread(target=work)
    closer = threading.Thread(target=stop)
    worker.start()
    try:
        assert entered.wait(20)
        closer.start()
        assert not closed.wait(0.2)
        with pytest.raises(CatalogueOwnedError):
            CatalogueOwnership(database_path=catalogue)
    finally:
        release.set()
        worker.join(30)
        if closer.ident is not None:
            closer.join(30)
        else:
            runtime.shutdown()
    assert closed.is_set()
    assert not failures
    with CatalogueOwnership(database_path=catalogue):
        pass


def test_cancellation_before_commit_rolls_back_and_keeps_cache_current(catalogue):
    from LiuXin_alpha.core.workflow_context import workflow_context

    class Claim:
        cancelled = False

        def raise_if_cancel_requested(self):
            if self.cancelled:
                raise RuntimeError("cancelled claim")

    claim = Claim()
    with create_core(**options(catalogue), start_jobs=False) as runtime:
        assert runtime.query("metadata.search", {})["total_count"] == 0
        with workflow_context(claim, str(runtime.database.uuid)):
            with owned_worker_library(
                runtime._catalogue_owner, **options(catalogue)
            ) as services:
                try:
                    with pytest.raises(RuntimeError, match="cancelled claim"):
                        with services.database.macros.transaction():
                            services.database.macros.insert_row(
                                "works", {"work_title": "Must roll back"}
                            )
                            claim.cancelled = True
                finally:
                    claim.cancelled = False
        assert runtime.query("metadata.search", {})["total_count"] == 0


def test_worker_store_configuration_is_visible_before_job_finishes(catalogue, tmp_path):
    from LiuXin_alpha.storage.api.storage_manager_api import ReplicaMode

    settings = {**options(catalogue), "enable_storage_manager": True}
    root = tmp_path / "books"
    root.mkdir()
    with create_core(**settings, start_jobs=False) as runtime:
        with owned_worker_library(runtime._catalogue_owner, **settings) as services:
            configured = services.library.storage.add_store(
                "Worker store",
                "filesystem",
                root,
                read_only=True,
                modes=(ReplicaMode.UNMANAGED,),
            )
            published = runtime.library.storage.get_store_configuration(
                configured.store_uuid
            )
            assert published.store_name == "Worker store"
            stable = runtime.library.storage.get_store(configured.store_uuid)
            services.database.macros.insert_row("works", {"work_title": "Next unit"})
            assert runtime.library.storage.get_store(configured.store_uuid) is stable


@pytest.fixture
def discovery(tmp_path, monkeypatch):
    monkeypatch.setenv("LIUXIN_CORE_RUNTIME_DIR", str(tmp_path / "discovery"))


@contextmanager
def attached(path, **changes):
    client = connect_or_start(**{**options(path), "cache_type": None, **changes})
    try:
        yield client
    finally:
        client.close()


def instance(client):
    return client.query("owner.info")["instance"]


def stop(client):
    try:
        client.command("shutdown", {})
    except RemoteProxyError:
        pass


def test_clients_needing_different_facilities_share_one_owner(catalogue, discovery):
    # What `liuxin catalogue` followed by a storage command asks for.
    with attached(catalogue) as plain:
        owner = instance(plain)
        with attached(catalogue, enable_storage_manager=True) as storing:
            assert instance(storing) == owner
            assert storing.query("storage.stores.list", {})["stores"] == []
    with attached(catalogue, enable_storage_manager=True) as later:
        assert instance(later) == owner
        stop(later)


def test_idle_owner_is_replaced_by_one_which_provides_more(catalogue, discovery):
    with attached(catalogue) as plain:
        owner = instance(plain)
        result(plain, "metadata.create", data={"title": "Kept"})
        with pytest.raises(ValueError, match="in use.*cache_type=schema_backed"):
            connect_or_start(**options(catalogue))
        assert instance(plain) == owner
    with attached(catalogue, cache_type="schema_backed") as cached:
        replacement = instance(cached)
        assert replacement != owner
        assert cached.query("metadata.search", {})["total_count"] == 1
        with attached(catalogue) as plain:
            assert instance(plain) == replacement
        stop(cached)


def test_owner_retires_only_while_idle():
    now, busy = [0.0], [True]
    state = OwnerSessions(
        "owner", "options", clock=lambda: now[0], busy=lambda: busy[0]
    )
    lease = {
        "action": "attach",
        "lease": "a" * 32,
        "instance": "owner",
        "fingerprint": "options",
        "protocol": 1,
    }
    retire = {"action": "retire", "lease": "b" * 32, "instance": "owner"}
    assert not state.session(retire)["retired"]
    busy[0] = False
    state.session(lease)
    assert not state.session(retire)["retired"]
    assert not state.should_stop(busy=False)
    now[0] = 31  # The client vanished without detaching.
    answer = state.session(retire)
    assert answer["retired"] and answer["state"] == "DRAINING"
    assert state.should_stop(busy=False)
    with pytest.raises(ValueError, match="stopping"):
        state.session(lease)


def test_default_settings_paths_match_whether_or_not_they_are_spelled_out():
    from LiuXin_alpha.configuration import ConfigurationPaths

    default = owner_host._json_value(ConfigurationPaths.resolve())
    omitted = owner_host._fingerprint({"configuration_paths": None})
    assert owner_host._fingerprint({"configuration_paths": default}) == omitted
    other = {**default, "preferences": "/elsewhere"}
    assert owner_host._fingerprint({"configuration_paths": other}) != omitted


def test_owner_which_stopped_before_attachment_is_started_again(
    catalogue, discovery, monkeypatch
):
    popen, started = subprocess.Popen, []

    def start(command, **settings):
        if started:
            child = popen(command, **settings)
        else:
            child = popen(
                [sys.executable, "-c", "import sys; sys.stdin.read()"], **settings
            )
        started.append(child)
        return child

    monkeypatch.setattr(owner_host.subprocess, "Popen", start)
    with attached(catalogue, create=True) as client:
        assert len(started) == 2
        assert client.query("metadata.search", {})["total_count"] == 0
        stop(client)
