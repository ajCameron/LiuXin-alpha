"""Run long storage and database operations as Core, with others getting their turn.

Real files and a real catalogue. Every job here runs where opening a catalogue fails the
test.
"""

from __future__ import annotations

import base64
import hashlib
import io
import random
import sqlite3
import threading
from contextlib import closing, contextmanager
from functools import partial
from types import SimpleNamespace
from uuid import uuid4

import pytest

from LiuXin_alpha.core import create_core
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.lifecycle import CoreShutdownError
from LiuXin_alpha.core.long_operations import Turn
from LiuXin_alpha.core.ownership import current_owner
from LiuXin_alpha.storage.api import Digest, ReplicaMode, ReplicaState
from LiuXin_alpha.storage.api.errors import StorageError, StorageUnavailable
from LiuXin_alpha.storage.api.storage_manager_api.replicas_api import (
    ReplicaLifecycleAPI,
)
from LiuXin_alpha.storage.durable_manager import StorageManager
from LiuXin_alpha.storage.operation_context import aside, give_way
from tests.core.test_claimed_work import run
from tests.core.test_store_sync_workflow import catalogue as catalogue
from tests.core.test_store_sync_workflow import empty as empty
from tests.core.test_store_sync_workflow import sealed as sealed

pytestmark = pytest.mark.usefixtures("sealed")
BOOKS = [b"first book", b"second book", b"third book"]


@pytest.fixture
def stores(catalogue, tmp_path):
    """Keep three files in one Store, with another Store which is empty."""
    manager = catalogue.runtime.library.storage
    main = manager.add_filesystem_store("Main", tmp_path / "main").store_uuid
    spare = manager.add_filesystem_store("Spare", tmp_path / "spare").store_uuid
    added = [
        manager.ingest_stream(io.BytesIO(book), preferred_store_ref=main)
        for book in BOOKS
    ]
    return SimpleNamespace(
        manager=manager,
        main=main,
        spare=spare,
        assets=[int(item.asset_record.digital_asset_id) for item in added],
        replicas=[int(item.replica_record.replica_id) for item in added],
        path=lambda name, number: next(
            path
            for path in (tmp_path / name).rglob("*")
            if path.is_file() and path.read_bytes() == BOOKS[number]
        ),
        files=lambda name: sorted(
            path.read_bytes() for path in (tmp_path / name).rglob("*") if path.is_file()
        ),
    )


def elsewhere(action, *arguments, **options):
    """Do something in another thread, and fail if it has to wait for this one."""
    done, failed = [], []

    def doing():
        try:
            done.append(action(*arguments, **options))
        except BaseException as error:
            failed.append(error)

    thread = threading.Thread(target=doing, name="somebody else", daemon=True)
    thread.start()
    thread.join(20)
    assert not thread.is_alive(), "It had to wait for the operation"
    assert not failed, failed
    return done[0]


def add_work(catalogue, title):
    payload = {"data": {"title": title}}
    return catalogue.runtime.command("metadata.create", payload)


def titles(catalogue):
    return {
        row["work_title"] for row in catalogue.runtime.database.macros.get_rows("works")
    }


# --- each operation ------------------------------------------------------------------


def test_copies_are_checked(catalogue, stores):
    stores.path("main", 1).write_bytes(b"something!!")
    good = run(catalogue, "storage.replica.verify", {"replica_id": stores.replicas[0]})
    assert good.result["healthy"]
    bad = run(catalogue, "storage.asset.verify", {"asset_id": stores.assets[1]}).result
    assert not bad["healthy"]
    states = [
        stores.manager.get_replica_record(number).state for number in stores.replicas
    ]
    assert states[:2] == [ReplicaState.VERIFIED, ReplicaState.CORRUPT]


def test_a_lost_file_is_found_and_restored(catalogue, stores):
    restored = run(
        catalogue,
        "storage.asset.restore",
        {"asset_id": stores.assets[0], "store": str(stores.spare)},
    ).result
    assert restored["ok"] and stores.files("spare") == [BOOKS[0]]
    stores.path("main", 0).unlink()
    replica = {"replica_id": stores.replicas[0]}
    assert not run(catalogue, "storage.replica.verify", replica).result["healthy"]
    # The library isn't healthy with a file missing, and the job says so.
    found = run(catalogue, "storage.reconcile.apply", {}, state="failed")
    assert "incomplete" in found.run.error_text
    record = stores.manager.get_replica_record(stores.replicas[0])
    assert record.state is ReplicaState.MISSING
    again = {"asset_id": stores.assets[0], "store": str(stores.main)}
    assert run(catalogue, "storage.asset.restore", again).result["ok"]
    assert stores.files("main") == sorted(BOOKS)


def test_missing_backups_are_made(catalogue, stores):
    spare = stores.manager.get_store_configuration(stores.spare)
    assert ReplicaMode.BACKUP in spare.supported_replica_modes
    report = run(catalogue, "storage.repair.apply", {"max_assets": 2}).result
    assert report["before"]["assets_available"] == 3
    assert report["before"]["assets_scanned"] == 2
    assert report["actions_failed"] == 0 and not report["after"]["actions"]
    assert stores.files("spare") == sorted(BOOKS[:2])


def test_a_store_is_emptied(catalogue, stores):
    report = run(
        catalogue,
        "storage.store.evacuate.apply",
        {"store": "Main", "destination_store": "Spare"},
    ).result
    assert report["ok"], report
    assert report["before"]["assets_available"] == 3
    assert stores.files("spare") == sorted(BOOKS) and stores.files("main") == []
    assert stores.manager.list_store_claims(stores.main) == []


@pytest.mark.parametrize("state", ["present", "unavailable"])
def test_emptying_goes_on_after_a_copy_which_nobody_checked(catalogue, stores, state):
    """It was cut off between writing and checking it, or the other Store was away then."""
    copy = stores.manager.replicate_digital_asset(
        stores.assets[0], destination_store_ref=stores.spare, verify=False
    )
    if state == "unavailable":
        catalogue.runtime.command("storage.store.delete", {"store": "Spare"})
        stores.manager.verify_replica(copy.replica_id)
        refresh = {"startup_on_add": True, "clear_existing": True, "strict": False}
        catalogue.runtime.command("storage.refresh", refresh)
    record = stores.manager.get_replica_record(copy.replica_id)
    assert record.state.value == state
    payload = {"store": "Main", "destination_store": "Spare"}
    assert run(catalogue, "storage.store.evacuate.apply", payload).result["ok"]
    assert stores.files("spare") == sorted(BOOKS) and stores.files("main") == []


def test_a_file_may_be_added_where_its_backup_is(catalogue, stores):
    """The backup stays one, and nothing is left for anybody to put right."""
    run(catalogue, "storage.repair.apply", {})
    before = list(stores.manager.iter_replica_records())
    added = stores.manager.ingest_stream(
        io.BytesIO(BOOKS[0]), preferred_store_ref=stores.spare
    )
    after = list(stores.manager.iter_replica_records())
    assert [(r.replica_id, r.mode) for r in after] == [
        (r.replica_id, r.mode) for r in before
    ]
    assert added.replica_record.mode is ReplicaMode.BACKUP
    assert added.replica_record.location.store_ref == stores.spare
    assert run(catalogue, "storage.reconcile.apply", {}).result["ok"]


def test_a_folder_is_registered_as_it_is_found(catalogue, tmp_path, monkeypatch):
    """Scanning holds nothing up, and each file's own record is made by Core."""
    from LiuXin_alpha.ingest import native_disk

    shelf = tmp_path / "shelf"
    shelf.mkdir()
    for name in ("a.epub", "b.epub"):
        (shelf / name).write_bytes(name.encode())
    measure, free = native_disk.measure_file, []

    def watched(path, key):
        free.append(elsewhere(catalogue.runtime._command_lock.acquire, timeout=1))
        return measure(path, key)

    monkeypatch.setattr(native_disk, "measure_file", watched)
    options = {"disk_path": str(shelf), "store_name": "Shelf"}
    payload = {"kind": "unmanaged-disk", "options": options}
    monkeypatch.setattr(
        catalogue.runtime, "_command_lock", FreeingLock(catalogue.runtime._command_lock)
    )
    report = run(catalogue, "storage.source.register", payload).result
    assert report["kind"] == "unmanaged_disk" and report["registered"]
    assert report["report"]["inserted_replicas"] == 2
    assert free == [True, True]


class FreeingLock:
    """Take and return the lock in one go, for a thread which only asks whether it is free."""

    def __init__(self, lock):
        self.lock = lock

    def __enter__(self):
        return self.lock.__enter__()

    def __exit__(self, *error):
        return self.lock.__exit__(*error)

    def __getattr__(self, name):
        return getattr(self.lock, name)

    def acquire(self, *arguments, **options):
        taken = self.lock.acquire(*arguments, **options)
        if options.get("timeout") == 1:
            self.lock.release()
        return taken


def test_the_database_is_copied_while_others_write(
    catalogue, stores, tmp_path, monkeypatch
):
    driver = catalogue.runtime.database.driver
    copy = driver.direct_backup

    def busy(path):
        elsewhere(add_work, catalogue, "Meanwhile")
        return copy(path)

    monkeypatch.setattr(driver, "direct_backup", busy)
    target = tmp_path / "copy.sqlite"
    payload = {"output_path": str(target), "verify": True}
    report = run(catalogue, "database.backup", payload).result
    assert report["verification"]["ok"]
    with closing(sqlite3.connect(target)) as opened:
        [(count,)] = opened.execute("SELECT COUNT(*) FROM digital_assets")
    assert count == 3


def test_upkeep_of_the_database_runs(catalogue, stores):
    assert run(catalogue, "database.vacuum", {}).result["vacuumed"]
    assert run(catalogue, "database.migrations.apply", {}).result["migrated"]
    assert run(catalogue, "storage.recovery.recover-pending", {}).result["ok"]
    add_work(catalogue, "Afterwards")


def test_recovery_names_the_file_which_it_gives_up(catalogue, stores):
    """It was cut off before anything was written, so there is nothing to recover."""
    operation = uuid4()
    with pytest.raises(StorageError):
        stores.manager.store_bytes(b"gone", store=uuid4(), operation_id=operation)
    payload = {"operation_id": str(operation)}
    given_up = run(
        catalogue, "storage.recovery.recover-pending", payload, state="failed"
    )
    assert str(operation) in given_up.run.result_json
    listed = catalogue.runtime.query("storage.recovery.list", {})["operations"]
    assert [entry["state"] for entry in listed][-1] == "failed"


# --- taking turns ---------------------------------------------------------------------


@pytest.mark.parametrize("slow", ["_look_at_replica", "get"])
def test_others_use_core_while_bytes_are_read(catalogue, stores, monkeypatch, slow):
    """Somebody adds a book in the middle, and it is there at once for everybody."""
    real, seen = getattr(StorageManager, slow), []

    def busy(manager, *arguments, **options):
        if not seen:
            seen.append("busy")
            elsewhere(add_work, catalogue, "Meanwhile")
            seen.append(elsewhere(titles, catalogue))
        return real(manager, *arguments, **options)

    monkeypatch.setattr(StorageManager, slow, busy)
    payload = {"asset_id": stores.assets[0], "store": str(stores.spare)}
    assert run(catalogue, "storage.asset.restore", payload).result["ok"]
    assert seen == ["busy", {"Meanwhile"}]


def test_planning_lets_others_in_between_files(catalogue, stores, monkeypatch):
    monkeypatch.setattr("LiuXin_alpha.core.long_operations.TURN_SECONDS", 0)
    aside_, turns = Turn.aside, []

    def counted(turn):
        turns.append(turn)
        return aside_(turn)

    monkeypatch.setattr(Turn, "aside", counted)
    run(catalogue, "storage.repair.apply", {})
    assert len(turns) >= 2 * len(BOOKS)


@pytest.mark.parametrize(
    "question", ["storage.repair.plan", "storage.store.evacuate.plan"]
)
def test_a_long_plan_lets_others_in(catalogue, stores, monkeypatch, question):
    """Somebody adds a book between two files."""
    monkeypatch.setattr("LiuXin_alpha.core.long_operations.TURN_SECONDS", 0)
    aside_, added = Turn.aside, []

    @contextmanager
    def busy(turn):
        with aside_(turn):
            if not added:
                added.append(elsewhere(add_work, catalogue, "Meanwhile"))
            yield

    monkeypatch.setattr(Turn, "aside", busy)
    plan = catalogue.runtime.query(
        question, {"store": "Main"} if "evac" in question else {}
    )
    assert plan["assets_available"] == 3 and added
    assert titles(catalogue) == {"Meanwhile"}


def test_the_lock_is_kept_where_letting_go_could_hurt(catalogue, stores):
    """In a transaction, in a nested call, and while the manager's own lock is held."""
    runtime = catalogue.runtime
    lock, manager = runtime._command_lock, stores.manager

    def free():
        with aside():
            return not lock._is_owned()

    with lock:  # An ordinary caller's lock is its own affair.
        assert not free()
    with Turn(runtime, lambda: None).taken():
        assert free() and lock._is_owned()
        with runtime.database.macros.transaction(serialized=True):
            assert not free()
        with lock:
            assert not free()
        with manager._lock:
            assert not free()
        assert free()
    assert not lock._is_owned()


def test_core_is_kept_while_the_same_bytes_are_being_added(
    catalogue, stores, monkeypatch
):
    """A client adding them too would wait for this, with Core's lock, and this for Core."""
    lock, kept = catalogue.runtime._command_lock, []
    look = StorageManager._look_at_replica

    def watched(manager, *arguments, **options):
        kept.append(lock._is_owned())
        return look(manager, *arguments, **options)

    monkeypatch.setattr(StorageManager, "_look_at_replica", watched)
    with Turn(catalogue.runtime, lambda: None).taken():
        stores.manager.ingest_stream(
            io.BytesIO(b"new"), preferred_store_ref=stores.main
        )
        assert kept == [True]
        stores.manager.verify_replica(stores.replicas[0])
        assert kept == [True, False]


def test_an_operation_stops_when_its_turn_comes_too_late(catalogue, stores):
    """What it looked up before is not recorded, as its claim has gone meanwhile."""
    checks = []

    def check():
        checks.append(len(checks))
        if len(checks) == 2:
            raise RuntimeError("no longer yours")

    record = stores.manager.get_replica_record(stores.replicas[0])
    with pytest.raises(RuntimeError, match="no longer yours"):
        with Turn(catalogue.runtime, check).taken():
            stores.manager.verify_replica(record.replica_id)
    assert stores.manager.get_replica_record(record.replica_id) == record
    assert not catalogue.runtime._command_lock._is_owned()


def test_a_failure_is_not_recorded_when_the_turn_comes_too_late(catalogue, stores):
    """The claim is looked at again after slow work which failed, too."""
    checks = []

    def check():
        checks.append(len(checks))
        if len(checks) == 2:
            raise RuntimeError("no longer yours")

    with pytest.raises(RuntimeError, match="no longer yours"):
        with Turn(catalogue.runtime, check).taken():
            with aside():
                raise OSError("the drive has gone")
    assert checks == [0, 1]
    assert not catalogue.runtime._command_lock._is_owned()


def test_an_operation_knows_which_core_it_runs_as(catalogue):
    with Turn(catalogue.runtime, lambda: None).taken():
        assert current_owner() is catalogue.runtime._catalogue_owner
        with aside():
            assert current_owner() is catalogue.runtime._catalogue_owner
    assert current_owner() is None


def changing(monkeypatch, *actions):
    """Let somebody else do one of these during each look at a file, and count the looks."""
    real, left, looks = StorageManager._look_at_replica, list(actions), []

    def look(manager, *arguments, **options):
        if threading.current_thread().name == "somebody else":
            return real(manager, *arguments, **options)
        looks.append(len(looks))
        if left:
            elsewhere(left.pop(0))
        return real(manager, *arguments, **options)

    monkeypatch.setattr(StorageManager, "_look_at_replica", look)
    return looks


def test_checking_a_file_goes_on_when_somebody_adds_it_again(
    catalogue, stores, monkeypatch
):
    """Adding looks at the copy which is there, and finds what the check does."""
    add = partial(
        catalogue.runtime.command,
        "storage.file.put",
        {
            "content_base64": base64.b64encode(BOOKS[0]).decode(),
            "original_name": "again.txt",
            "store_uuid": str(stores.main),
        },
    )
    looks = changing(monkeypatch, add)
    payload = {"replica_id": stores.replicas[0]}
    assert run(catalogue, "storage.replica.verify", payload).result["healthy"]
    assert looks == [0]


def test_a_file_is_looked_at_again_when_somebody_finds_something_else(
    catalogue, stores, monkeypatch
):
    """They only saw that it is there, twice, and the third look is the one recorded."""
    glance = partial(
        stores.manager.verify_replica, stores.replicas[0], calculate_digests=False
    )
    looks = changing(monkeypatch, glance, glance)
    payload = {"replica_id": stores.replicas[0]}
    assert run(catalogue, "storage.replica.verify", payload).result["healthy"]
    assert looks == [0, 1, 2]
    record = stores.manager.get_replica_record(stores.replicas[0])
    assert record.state is ReplicaState.VERIFIED


def test_copying_a_file_succeeds_if_somebody_else_makes_the_copy(
    catalogue, stores, monkeypatch
):
    """Both wanted the same copy, and it is there. Asking for it once more is refused."""
    get, added = StorageManager.get, []

    def busy(manager, *arguments, **options):
        if not added:
            added.append("busy")
            put = {
                "content_base64": base64.b64encode(BOOKS[0]).decode(),
                "original_name": "same.txt",
                "store_uuid": str(stores.spare),
            }
            added.append(elsewhere(catalogue.runtime.command, "storage.file.put", put))
        return get(manager, *arguments, **options)

    monkeypatch.setattr(StorageManager, "get", busy)
    payload = {"asset_id": stores.assets[0], "store": str(stores.spare)}
    restored = run(catalogue, "storage.asset.restore", payload).result
    assert restored["replica"]["replica_id"] == added[1]["replica_id"]
    assert stores.files("spare") == [BOOKS[0]]
    again = run(catalogue, "storage.asset.restore", payload, state="failed")
    assert "already has a live Replica claim" in again.run.error_text


def test_checking_a_file_which_is_removed_meanwhile_fails_at_once(
    catalogue, stores, monkeypatch
):
    remove = partial(
        stores.manager.remove_replica, stores.replicas[0], delete_bytes=False
    )
    looks = changing(monkeypatch, remove)
    payload = {"replica_id": stores.replicas[0]}
    done = run(catalogue, "storage.replica.verify", payload, state="failed")
    assert "already deleted" in done.run.error_text
    assert looks == [0]
    record = stores.manager.get_replica_record(stores.replicas[0])
    assert record.state is ReplicaState.DELETED


def test_opening_a_store_anew_does_not_make_its_files_unavailable(
    catalogue, stores, monkeypatch
):
    """Reading through the old one may fail then, and says nothing about the file."""
    old = stores.manager.get_store(stores.main)
    stat, asked = type(old).stat, []

    def closed_meanwhile(store, *arguments, **options):
        asked.append(store is old)
        if store is old:
            payload = {"startup_on_add": True, "clear_existing": True, "strict": False}
            elsewhere(catalogue.runtime.command, "storage.refresh", payload)
            raise StorageUnavailable("This Store has been closed")
        return stat(store, *arguments, **options)

    monkeypatch.setattr(type(old), "stat", closed_meanwhile)
    payload = {"replica_id": stores.replicas[0]}
    assert run(catalogue, "storage.replica.verify", payload).result["healthy"]
    assert asked[:2] == [True, False]
    record = stores.manager.get_replica_record(stores.replicas[0])
    assert record.state is ReplicaState.VERIFIED


def test_core_closes_after_the_file_being_checked(tmp_path, monkeypatch):
    """A real worker is in the middle of its slow work when Core is told to close."""
    library = {
        "database_path": str(tmp_path / "library.sqlite"),
        "durable_job_path": str(tmp_path / "jobs.sqlite"),
    }
    entered, release = threading.Event(), threading.Event()
    real = StorageManager._look_at_replica

    def slow(manager, *arguments, **options):
        entered.set()
        assert release.wait(20)
        return real(manager, *arguments, **options)

    with create_core(**library, create=True) as core:
        manager = core.library.storage
        manager.add_filesystem_store("Main", tmp_path / "main")
        added = manager.ingest_stream(io.BytesIO(BOOKS[0]))
        replica = int(added.replica_record.replica_id)
        monkeypatch.setattr(StorageManager, "_look_at_replica", slow)
        core.command("storage.replica.verify", {"replica_id": replica})
        assert entered.wait(10)
        (job,) = core.query("jobs.list")["jobs"]
        with pytest.raises(CoreShutdownError) as waiting:
            core.shutdown(timeout_seconds=0.2)
        assert waiting.value.code == "shutdown_timeout"
        release.set()
        assert core.shutdown(timeout_seconds=20) == 0
    monkeypatch.undo()
    with create_core(**library, create=False) as core:
        done = core.query("jobs.wait", {"job_id": job["job_id"], "timeout_s": 20})
        assert done["job"]["state"] == "succeeded", done
        record = core.library.storage.get_replica_record(replica)
        assert record.state is ReplicaState.VERIFIED


def test_cancelling_stops_before_the_next_copy(catalogue, stores, monkeypatch):
    replicate, made = StorageManager.replicate_digital_asset, []

    def cancelling(manager, *arguments, **options):
        made.append(replicate(manager, *arguments, **options))
        catalogue.repository.request_cancel(catalogue.last().job_run_id)
        return made[-1]

    monkeypatch.setattr(StorageManager, "replicate_digital_asset", cancelling)
    run(catalogue, "storage.repair.apply", {}, state="cancelled")
    assert len(made) == 1 and len(stores.files("spare")) == 1


def test_the_cache_shows_a_change_as_soon_as_others_can_look(catalogue, stores):
    cache = catalogue.runtime.services.cache
    reads, catch_up = [], cache.catch_up
    cache.catch_up = lambda: reads.append(1) or catch_up()
    try:
        with Turn(catalogue.runtime, lambda: None).taken():
            with aside():
                pass
            unchanged = len(reads)
            stores.manager.verify_replica(stores.replicas[0])
            give_way()
            with aside():
                assert len(reads) == unchanged + 1
    finally:
        del cache.catch_up


# --- lists ----------------------------------------------------------------------------


def test_lists_from_columns_match_the_records(catalogue, stores):
    manager = stores.manager
    manager.replicate_digital_asset(
        stores.assets[0], destination_store_ref=stores.spare
    )
    stores.path("main", 1).unlink()
    manager.verify_replica(stores.replicas[1])
    manager.remove_replica(stores.replicas[2], delete_bytes=False)
    for store in (stores.main, stores.spare):
        assert manager.list_store_claims(
            store
        ) == ReplicaLifecycleAPI.list_store_claims(manager, store)
    for states in ({ReplicaState.MISSING}, set(ReplicaState), {ReplicaState.DELETING}):
        for page in ({}, {"limit": 1}, {"offset": 1, "limit": 2}, {"offset": 9}):
            assert manager.list_replica_ids(
                states, **page
            ) == ReplicaLifecycleAPI.list_replica_ids(manager, states, **page)
    for limit in (None, 0, 2):
        listed = manager.list_digital_asset_ids(limit=limit)
        assert listed == ReplicaLifecycleAPI.list_digital_asset_ids(
            manager, limit=limit
        )
    digest = Digest("sha256", hashlib.sha256(BOOKS[0]).hexdigest())
    assert manager.find_digital_asset_record_by_digest(digest) is not None


# --- all at once ----------------------------------------------------------------------


@pytest.mark.parametrize("seed", range(3))
def test_operations_race_clients_who_use_the_same_files(catalogue, stores, seed):
    """Nobody waits for ever, and every copy which Core knows of is there and whole."""
    runtime, manager = catalogue.runtime, stores.manager
    stop, failed = threading.Event(), []

    def client(number):
        chance = random.Random(f"{seed}:{number}")
        while not stop.is_set():
            book = chance.choice([*BOOKS, b"extra %d" % chance.randrange(4)])
            content = base64.b64encode(book).decode("ascii")
            action, payload = chance.choice(
                [
                    ("metadata.create", {"data": {"title": f"Book {number}"}}),
                    (
                        "storage.file.put",
                        {
                            "content_base64": content,
                            "original_name": "a.txt",
                            "store_uuid": chance.choice(
                                [str(stores.main), str(stores.spare)]
                            ),
                        },
                    ),
                ]
            )
            try:
                runtime.command(action, payload)
            except Exception as error:
                # A Store which is being emptied may lose what was just put there.
                failed.append(f"{action}: {error}")

    clients = [
        threading.Thread(target=client, args=(number,), daemon=True)
        for number in range(4)
    ]
    for thread in clients:
        thread.start()
    try:
        for asset in stores.assets:
            there = {"asset_id": asset, "store": str(stores.spare)}
            runtime.execute_command(CoreCommand("storage.asset.restore", there))
            done = catalogue.work()
            # A client may have put it there before the job began.
            assert done.state == "succeeded" or "already has a live" in done.error_text
        emptied = {"store": "Main", "destination_store": "Spare"}
        for command, payload in (
            ("storage.repair.apply", {}),
            ("storage.store.evacuate.apply", emptied),
            ("storage.reconcile.apply", {}),
            ("storage.repair.apply", {}),
        ):
            runtime.execute_command(CoreCommand(command, payload))
            catalogue.work()  # Clients may leave it something more to do.
            assert catalogue.last().error_text in (None, "") or (
                "incomplete effects" in catalogue.last().error_text
            ), catalogue.last().error_text
    finally:
        stop.set()
        for thread in clients:
            thread.join(60)
    assert not any(thread.is_alive() for thread in clients)
    assert not failed, failed[:5]
    for asset in manager.iter_digital_asset_records():
        held = [
            record
            for record in manager.iter_replica_records(
                digital_asset_id=asset.digital_asset_id
            )
            if record.state is not ReplicaState.DELETED
        ]
        assert held, asset
        for record in held:
            report = manager.verify_replica(record.replica_id)
            assert report.healthy, (record, report)
