"""Interfere with every kind of job, in the gaps where it has let go of Core's lock.

A storm of clients only hits a gap by luck. Here somebody does one thing in one chosen gap of
one job: adds the file which is being copied, removes it, reopens its Store, cancels the job,
takes its claim away, closes the library. Then the catalogue, the files and the cache have to
agree, whatever became of the job, and asking for the job again has to finish it.

Run it through ``scripts/run_core_torture_tests.py --scope gaps``.
"""

from __future__ import annotations

import base64
import hashlib
import io
import os
import random
import shutil
import sqlite3
import threading
import time
from contextlib import closing, contextmanager, suppress
from pathlib import Path
from uuid import uuid4

import pytest

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreError, CoreShutdownError
from LiuXin_alpha.core.long_operations import Turn
from LiuXin_alpha.core.worker_gateway import WorkerGateway
from LiuXin_alpha.storage.api import ReplicaState
from LiuXin_alpha.storage.api.errors import StorageError
from tests.core.test_metadata_races import assert_nothing_stale
from tests.core.test_store_sync_workflow import OPTIONS, Catalogue
from tests.core.test_store_sync_workflow import sealed as sealed
from tests.ingest.test_web_acquisition import site as site
from tests.support.core_crash import disposable_database
from tests.support.embedded_metadata_books import epub_bytes

pytestmark = [
    pytest.mark.usefixtures("sealed"),
    pytest.mark.skipif(
        os.environ.get("LIUXIN_CORE_TORTURE") != "1",
        reason="use scripts/run_core_torture_tests.py for deadlines and evidence",
    ),
]
CLIENTS = int(os.environ.get("LIUXIN_TORTURE_CLIENTS", "4"))
ROUNDS = int(os.environ.get("LIUXIN_TORTURE_ROUNDS", "3"))
SEED = int(os.environ.get("LIUXIN_TORTURE_SEED", "0"))
BACKEND = os.environ.get("LIUXIN_TORTURE_BACKEND", "SQLite")
BOOKS = [b"first book" * 50, b"second book" * 50, b"third book" * 50]


ENDED = ("succeeded", "failed", "cancelled", "aborted", "timed_out")


# --- the library ---------------------------------------------------------------------


def opened(root, location, **options):
    """Open a library whose jobs the test runs by itself, unless it says otherwise."""
    from LiuXin_alpha.core.factory import create_core

    return create_core(
        database_path=location.get("database_path"),
        database_metadata=location,
        db_type=BACKEND,
        durable_job_path=root / "jobs.sqlite",
        enable_maintenance=False,
        cache_type="schema_backed",
        backup=False,
        **{"start_jobs": False, **options},
    )


@pytest.fixture(scope="module")
def template(tmp_path_factory):
    """Make one empty library for the tests to copy."""
    root = tmp_path_factory.mktemp("template")
    if BACKEND != "PostgreSQL":
        location = {"database_path": str(root / "library.sqlite")}
        with opened(root, location, create=True):
            pass
        yield location["database_path"]
        return
    url = os.environ["LIUXIN_TEST_POSTGRES_URL"]
    with disposable_database(url) as (name, private):
        with opened(root, {"postgres_url": private, "schema": "library"}, create=True):
            pass
        yield url, name


@pytest.fixture
def library(template, tmp_path):
    """Say where this test's own library is."""
    if BACKEND != "PostgreSQL":
        shutil.copyfile(template, tmp_path / "library.sqlite")
        yield {"database_path": str(tmp_path / "library.sqlite")}
        return
    with disposable_database(*template) as (_, private):
        yield {"postgres_url": private, "schema": "library"}


class Place(Catalogue):
    """A library with three files in one Store, and everything which jobs need."""

    def __init__(self, runtime, root, location, site):
        self.root, self.location, self.site = root, location, site
        self.spoiled: set[Path] = set()
        self.given_up: set[bytes] = set()
        self.orphans_expected = False
        self.submitted = 0
        self.open(runtime)
        with runtime._command_lock:  # A worker may be looking for jobs already.
            self.fill(root)

    def fill(self, root):
        manager = self.manager
        self.main = manager.add_filesystem_store("Main", root / "main").store_uuid
        self.spare = manager.add_filesystem_store("Spare", root / "spare").store_uuid
        self.folders = {self.main: root / "main", self.spare: root / "spare"}
        added = [
            manager.ingest_stream(io.BytesIO(book), preferred_store_ref=self.main)
            for book in BOOKS
        ]
        self.assets = [int(item.asset_record.digital_asset_id) for item in added]
        self.replicas = [int(item.replica_record.replica_id) for item in added]
        self.books = root / "books"
        for number in range(3):
            folder = self.books / str(number)
            folder.mkdir(parents=True)
            (folder / "book.epub").write_bytes(
                epub_bytes(f"Book {number}", ["Jane Austen"], tags=["Gothic"])
            )

    def open(self, runtime):
        """Use this Core from now on. Jobs run in the test's own thread if it says so."""
        super().__init__(runtime, self.root / "library.sqlite")
        service = runtime._durable_jobs
        self.worker.handlers.register(service._handler)
        if service._thread is None:
            service._start_worker = lambda: None

    @property
    def manager(self):
        return self.runtime.library.storage

    def submit(self, command, payload):
        self.submitted += 1
        self.runtime.execute_command(
            CoreCommand(command, payload, command_id=uuid4().hex)
        )

    def work(self):
        """Do the submitted job, or wait until the library's own worker has."""
        if self.runtime._durable_jobs._thread is None:
            return super().work()
        deadline = time.monotonic() + 300
        while time.monotonic() < deadline:
            runs = self.repository.list_runs()
            if len(runs) >= self.submitted and all(run.state in ENDED for run in runs):
                return self.last()
            time.sleep(0.1)
        raise AssertionError("The jobs did not end")

    def files(self):
        """List every file in the two Stores."""
        return {
            path
            for folder in self.folders.values()
            for path in folder.rglob("*")
            if path.is_file()
        }


@pytest.fixture
def place(library, tmp_path, site):
    with opened(tmp_path, library) as runtime:
        yield Place(runtime, tmp_path, library, site)


# --- the jobs ------------------------------------------------------------------------


def lose(place, number):
    """Delete a file behind Core's back, and let Core find that out."""
    held = place.runtime
    place.manager.replicate_digital_asset(
        place.assets[number], destination_store_ref=place.spare
    )
    path_of(place, place.replicas[number]).unlink()
    with held._command_lock:
        place.manager.verify_replica(place.replicas[number])


def a_plan_to_back_up(place):
    record = place.manager.get_replica_record(place.replicas[0])
    return {
        "workflow_name": "nightly",
        "workflow_kind": "squashfs_pack",
        "output_target": str(place.root / "nightly.sqsh"),
        "staging_target": str(place.root / "nightly-stage"),
        "sources": [
            {
                "source_kind": "local_path",
                "source_identifier": str(place.books / "1" / "book.epub"),
                "archive_path": "1.epub",
            },
            {
                "source_kind": "store_location",
                "source_identifier": {
                    "store_ref": str(place.main),
                    "key": record.location.key,
                },
                "archive_path": "main.txt",
                "source_store_ref": str(place.main),
            },
        ],
    }


def saved_backup(place):
    saved = place.runtime.command(
        "backup.workflow.save", {"workflow_spec": a_plan_to_back_up(place)}
    )
    return "backup.workflow.start", {"workflow_id": saved["workflow_id"]}


def website(place):
    place.manager.add_filesystem_store("Kept", place.root / "managed")
    kept = next(
        store
        for store in place.manager.iter_store_configurations()
        if store.store_name == "Kept"
    )
    return "ingest.web.start", {
        "options": {
            "root_url": place.site["root"],
            "requests_per_hour": 0,
            "mode": "download",
            "destination": str(kept.store_uuid),
            "min_free_bytes": 0,
            "state_directory": str(place.root / "web"),
        }
    }


def metadata_plan(place):
    place.submit("ingest.disk.start", {"disk_path": str(place.books)})
    assert place.work().state == "succeeded", place.last().error_text
    store = next(
        row
        for row in place.runtime.database.macros.get_rows("stores")
        if row["store_name"] not in ("Main", "Spare")
    )
    return "ingest.metadata.plan", {"store_id": store["store_id"]}


def lost_file(place):
    lose(place, 0)
    return "storage.asset.restore", {
        "asset_id": place.assets[0],
        "store": str(place.main),
    }


def everything_backed_up(place):
    """Give every file its backup first, as reconciling is not content without."""
    place.submit("storage.repair.apply", {})
    assert place.work().state == "succeeded", place.last().error_text
    return "storage.reconcile.apply", {}


def emptied(place):
    return "storage.store.evacuate.apply", {
        "store": "Main",
        "destination_store": "Spare",
    }


# Each makes what its job needs, and answers with the job.
JOBS = {
    "check a copy": lambda place: (
        "storage.replica.verify",
        {"replica_id": place.replicas[0]},
    ),
    "check a file": lambda place: (
        "storage.asset.verify",
        {"asset_id": place.assets[0], "all_replicas": True},
    ),
    "copy a file": lambda place: (
        "storage.asset.restore",
        {"asset_id": place.assets[0], "store": str(place.spare)},
    ),
    "bring back a lost file": lost_file,
    "make missing backups": lambda place: ("storage.repair.apply", {}),
    "empty a Store": emptied,
    "reconcile": everything_backed_up,
    "audit": lambda place: ("storage.audit.start", {"request_key": uuid4().hex}),
    "register a folder": lambda place: (
        "storage.source.register",
        {
            "kind": "unmanaged-disk",
            "options": {"disk_path": str(place.books), "store_name": "Shelf"},
        },
    ),
    "back up the database": lambda place: (
        "database.backup",
        {"output_path": str(place.root / f"{uuid4().hex}.sqlite"), "verify": True},
    ),
    "sync a folder": lambda place: (
        "sync.store.start",
        {
            "sync_kwargs": {
                **OPTIONS,
                "mode": "local",
                "store_root_uri": str(place.books),
                "store_kind": "unmanaged",
            }
        },
    ),
    "import a folder": lambda place: (
        "ingest.disk.start",
        {
            "disk_path": str(place.books),
            "store_name": "Originals",
            "folder_options": {
                "copy_root": str(place.root / "managed"),
                "copy_name": "Managed",
            },
        },
    ),
    "download a website": website,
    "plan a metadata import": metadata_plan,
    "make a saved backup": saved_backup,
}

if BACKEND == "PostgreSQL":
    # These need files or tables which a library on a server doesn't have.
    del JOBS["back up the database"], JOBS["make a saved backup"]


# --- somebody else -------------------------------------------------------------------


def path_of(place, replica_id):
    """Say where a copy is on this disk."""
    with place.runtime._command_lock:  # Going around Core could block it for ever.
        location = place.manager.get_replica_record(replica_id).location
    return place.folders[location.store_ref] / location.key


def add_again(place):
    for store in (place.main, place.spare):
        place.runtime.command(
            "storage.file.put",
            {
                "content_base64": base64.b64encode(BOOKS[0]).decode("ascii"),
                "original_name": "again.txt",
                "store_uuid": str(store),
            },
        )


def check_all(place):
    with place.runtime._command_lock:
        for record in list(place.manager.iter_replica_records()):
            if record.state not in (ReplicaState.DELETED, ReplicaState.DELETING):
                place.manager.verify_replica(record.replica_id)


def unlink(place):
    """Delete the third file's copy from the disk."""
    path = path_of(place, place.replicas[2])
    path.unlink(missing_ok=True)
    place.spoiled.add(path)
    place.given_up.add(BOOKS[2])


def remove(place):
    """Take the first file's copy out of the catalogue, and leave its bytes."""
    with place.runtime._command_lock:
        record = place.manager.get_replica_record(place.replicas[0])
        if record.state is not ReplicaState.DELETED:
            place.manager.remove_replica(place.replicas[0], delete_bytes=False)
    place.orphans_expected = True
    place.given_up.add(BOOKS[0])


def forget(place):
    """Make the catalogue forget the first file altogether."""
    with place.runtime._command_lock:
        for record in list(place.manager.iter_replica_records()):
            if int(record.digital_asset_id) == place.assets[0]:
                place.manager.remove_replica(
                    record.replica_id, delete_bytes=False, retain_tombstone=False
                )
        place.manager.forget_digital_asset(place.assets[0])
    place.orphans_expected = True
    place.given_up.add(BOOKS[0])


def reopen_stores(place):
    place.runtime.command(
        "storage.refresh",
        {"startup_on_add": True, "clear_existing": True, "strict": False},
    )


def unplug(place):
    place.runtime.command("storage.store.delete", {"store": "Spare"})


def change_store(place, store, **changes):
    place.runtime.command("storage.store.update", {"store": store, "changes": changes})


def rename_store(place):
    change_store(place, "Spare", name="Other")
    change_store(place, "Other", name="Spare")


def lock_store(place):
    """Let nothing more be written to the other Store."""
    change_store(place, "Spare", read_only=True)


def edit(place):
    made = place.runtime.command("metadata.create", {"data": {"title": "Meanwhile"}})
    found = place.runtime.query("metadata.search", {"query": "Meanwhile"})
    assert made and found["references"]


def damage(place):
    """Spoil the second file's bytes on the disk."""
    path = path_of(place, place.replicas[1])
    if path.is_file():
        path.write_bytes(b"spoiled")
        place.spoiled.add(path)
        place.given_up.add(BOOKS[1])


def cancel(place):
    place.repository.request_cancel(place.last().job_run_id)


def take_claim(place):
    """Let the worker's claim run out, as if it had been asleep for an hour."""
    with (
        closing(sqlite3.connect(place.runtime._durable_jobs.path)) as connection,
        connection,
    ):
        connection.execute(
            "UPDATE job_runs SET lease_expires_timestamp_ep_k=1 WHERE job_run_id=?",
            (place.last().job_run_id,),
        )
    place.repository.recover_expired_runs()


def close(place):
    """Ask Core to close. It waits for the job, and takes no new work."""
    with pytest.raises(CoreShutdownError):
        place.runtime.shutdown(timeout_seconds=0.1)


ACTIONS = {
    "nobody": lambda place: None,
    "adds the same file": add_again,
    "checks every copy": check_all,
    "removes a copy": remove,
    "forgets the file": forget,
    "reopens the Stores": reopen_stores,
    "removes a Store": unplug,
    "renames a Store": rename_store,
    "makes a Store read-only": lock_store,
    "edits metadata": edit,
    "spoils a file": damage,
    "deletes a file from the disk": unlink,
    "cancels the job": cancel,
    "takes the claim": take_claim,
}


# --- the gaps ------------------------------------------------------------------------


class Gaps:
    """Count the moments at which a job lets others in, and use one of them."""

    def __init__(self, place, monkeypatch):
        self.place, self.seen, self.errors = place, 0, []
        self.chosen, self.action = 0, None
        aside, deliver = Turn.aside, WorkerGateway.deliver

        @contextmanager
        def watched_aside(turn):
            with aside(turn):
                self.gap()
                yield
                self.gap()

        def watched_deliver(gateway, *arguments, **options):
            self.gap()
            answer = deliver(gateway, *arguments, **options)
            self.gap()
            return answer

        monkeypatch.setattr(Turn, "aside", watched_aside)
        monkeypatch.setattr(WorkerGateway, "deliver", watched_deliver)
        self.worker = threading.get_ident()

    def gap(self):
        mine = threading.current_thread()
        if mine.ident != self.worker and mine.name != "core-durable-jobs":
            return
        if self.place.runtime._command_lock._is_owned():
            return  # It couldn't let go here.
        self.seen += 1
        if self.seen == self.chosen:
            self.meet(self.action)

    def meet(self, action):
        """Do something in another thread, which must not have to wait for the job."""

        def doing():
            try:
                action(self.place)
            except BaseException as error:
                self.errors.append(error)

        thread = threading.Thread(target=doing, name="somebody else", daemon=True)
        thread.start()
        thread.join(30)
        assert not thread.is_alive(), "Somebody had to wait for the job"


# --- what has to hold ----------------------------------------------------------------


def whole(place, record):
    """Tell whether a copy's file is on the disk, with the bytes it should have."""
    path = path_of(place, record.replica_id)
    asset = place.manager.get_digital_asset_record(record.digital_asset_id)
    expected = {
        digest.value for digest in asset.digests if digest.algorithm == "sha256"
    }
    return path.is_file() and expected == {
        hashlib.sha256(path.read_bytes()).hexdigest()
    }


def assert_in_order(place, *, unplugged=False, left_behind=False):
    """
    Compare what the catalogue says with the files.

    A file without a record may be left behind by a job which was stopped after writing it.
    A Store which was away may have left good files marked as out of reach.
    """
    runtime, manager = place.runtime, place.manager
    assert runtime.database.macros.current_transaction_connection() is None
    known, lost = set(), []
    with runtime._command_lock:
        ours = [
            record
            for record in manager.iter_replica_records()
            if record.location.store_ref in place.folders
        ]
        for record in ours:
            path = path_of(place, record.replica_id)
            assert record.state is not ReplicaState.DELETING, record
            if record.state is ReplicaState.DELETED:
                continue
            known.add(path)
            if path in place.spoiled:
                continue  # Nobody may have looked at it since.
            if record.state in (ReplicaState.VERIFIED, ReplicaState.PRESENT):
                assert whole(place, record), record
            else:
                lost.append(record)
        for record in lost:
            if unplugged and record.state is ReplicaState.UNAVAILABLE:
                continue
            # Only what was really lost may be called so.
            assert not whole(place, record), record
    if not (place.orphans_expected or left_behind):
        assert place.files() - known == set()
    for book in BOOKS:
        # Nobody may lose the last good copy of a file which wasn't removed or spoiled.
        if book not in place.given_up:
            assert any(path.read_bytes() == book for path in known if path.is_file())


# What may be seen after each, apart from the job having succeeded.
HARMLESS = {"nobody", "checks every copy", "edits metadata", "reopens the Stores"}
HARMLESS |= {"adds the same file", "renames a Store"}
# An active copy is where the backup would go, and the Store isn't empty any more.
IN_THE_WAY = {"make missing backups", "empty a Store"}
STOPPED = {"cancels the job", "takes the claim"}
GONE = {
    "removes a copy",
    "forgets the file",
    "spoils a file",
    "deletes a file from the disk",
}
ALREADY_THERE = "already has a live Replica claim"


# A finished file which nobody recorded stays, and is not overwritten by a retry.
NOT_OVERWRITTEN = ("destination already exists", "backup output already exists")


def outcome_is_explained(done, job, action, *, again=False):
    """Tell whether somebody's interference accounts for how the job ended."""
    told = (done.error_text or "") + (done.result_json or "")
    if done.state == "succeeded":
        return True
    if job in ("copy a file", "bring back a lost file") and ALREADY_THERE in told:
        return again or action == "adds the same file"
    if again and any(reason in told for reason in NOT_OVERWRITTEN):
        return job in ("back up the database", "make a saved backup")
    if action == "adds the same file" and job in IN_THE_WAY:
        return not again or job == "make missing backups"
    return action in GONE or not (again or action in HARMLESS)


def gaps_to_use(job, action, gaps):
    """Choose some of a job's gaps by seed, or all of them in a long run."""
    wanted = 1 if ROUNDS < 10 else ROUNDS // 5
    chance = random.Random(f"{SEED}:{BACKEND}:{job}:{action}")
    return sorted(chance.sample(range(1, gaps + 1), min(gaps, wanted)))


# How many gaps each job has if nobody interferes.
GAPS = {
    "check a copy": 2,
    "check a file": 2,
    "copy a file": 6,
    "bring back a lost file": 10,
    "make missing backups": 24,
    "empty a Store": 24,
    "reconcile": 12,
    "audit": 6,
    "register a folder": 4,
    "back up the database": 4,
    "sync a folder": 4,
    "import a folder": 18,
    "download a website": 22,
    "plan a metadata import": 10,
    "make a saved backup": 12,
}


@pytest.mark.parametrize("job", JOBS)
def test_a_job_has_the_gaps_it_should(place, monkeypatch, job):
    """If this fails, a job holds everybody up for longer than it did, or the table is old."""
    command, payload = JOBS[job](place)
    gaps = Gaps(place, monkeypatch)
    place.submit(command, payload)
    done = place.work()
    assert done.state == "succeeded", done.error_text
    assert gaps.seen >= GAPS[job]
    assert_in_order(place)


def actions_to_use(job):
    """
    Meet every job with everything, except where a library takes 20 seconds to open.

    There, two of them have to do. Gaps don't depend on the database, and the other
    backends try everything. What may is how connections and transactions are used.
    """
    if BACKEND != "PostgreSQL" or ROUNDS >= 10:
        return list(ACTIONS)
    chance = random.Random(f"{SEED}:{job}")
    return chance.sample(sorted(set(ACTIONS) - {"nobody"}), 2)


@pytest.mark.parametrize(
    ("job", "action", "gap"),
    [
        (job, action, gap)
        for job in JOBS
        for action in actions_to_use(job)
        for gap in gaps_to_use(job, action, GAPS[job])
    ],
)
def test_somebody_interferes_in_a_gap(place, monkeypatch, job, action, gap):
    command, payload = JOBS[job](place)
    gaps = Gaps(place, monkeypatch)
    gaps.chosen, gaps.action = gap, ACTIONS[action]
    place.submit(command, payload)
    done = place.work()
    assert gaps.seen >= gap and not gaps.errors, gaps.errors
    assert outcome_is_explained(done, job, action), (done.state, done.error_text)
    away = action == "removes a Store"
    assert_in_order(place, unplugged=away, left_behind=away or action in STOPPED)

    # Put right what can be, and ask for the same again.
    gaps.action = None
    if action == "makes a Store read-only":
        change_store(place, "Spare", read_only=False)
    reopen_stores(place)
    done = ask_again(place, done, command, payload)
    assert outcome_is_explained(done, job, action, again=True), done.error_text
    check_all(place)
    place.spoiled.clear()
    assert_in_order(place, left_behind=away)
    assert_nothing_stale(place.runtime)


def ask_again(place, first, command, payload):
    """Retry a job which was stopped or failed, and ask for a finished one once more."""
    if first.state == "succeeded":
        place.submit(command, {**payload, **as_if_new(place, command)})
        return place.work()
    place.repository.retry_run(
        first.job_run_id, request_key=uuid4().hex, acknowledge_possible_effects=True
    )
    place.submitted += 1
    return place.work()


def as_if_new(place, command):
    """Give what has to differ from the last request of this kind."""
    if command == "storage.audit.start":
        return {"request_key": uuid4().hex}  # Or it answers with the old result.
    if command == "database.backup":
        return {"output_path": str(place.root / f"{uuid4().hex}.sqlite")}
    if command == "ingest.disk.start":
        return {"folder_options": {"copy_store_uuid": managed_store(place)}}
    return {}


def managed_store(place):
    (store,) = (
        store.store_uuid
        for store in place.manager.iter_store_configurations()
        if store.store_name == "Managed"
    )
    return str(store)


@pytest.mark.parametrize("job", JOBS)
def test_core_is_closed_in_a_gap(library, tmp_path, site, monkeypatch, job):
    """It closes once the job has ended, and the next Core can do the job."""
    with opened(tmp_path, library, start_jobs=True) as runtime:
        place = Place(runtime, tmp_path, library, site)
        command, payload = JOBS[job](place)
        gaps = Gaps(place, monkeypatch)
        (gaps.chosen,) = gaps_to_use(job, "closes", GAPS[job])[:1]
        gaps.action = close
        place.submit(command, payload)
        first = place.work()
        assert gaps.seen >= gaps.chosen and not gaps.errors, gaps.errors
        assert first.state in ("succeeded", "failed", "cancelled"), first.error_text
        assert runtime.shutdown(timeout_seconds=30) == 0
    with opened(place.root, place.location) as following:
        place.open(following)
        assert_in_order(place, left_behind=first.state != "succeeded")
        done = ask_again(place, first, command, payload)
        assert outcome_is_explained(done, job, "", again=True), done.error_text
        assert_in_order(place)


# --- everything at once --------------------------------------------------------------


def test_a_storm_of_clients_and_every_kind_of_job(library, tmp_path, site):
    """Real workers, and clients who do everything above at any moment they like."""
    with opened(tmp_path, library, start_jobs=True) as runtime:
        place = Place(runtime, tmp_path, library, site)
        stop, waits = threading.Event(), []
        jobs = [(job, *JOBS[job](place)) for job in STORMED]

        def client(number):
            chance = random.Random(f"{SEED}:{number}")
            while not stop.is_set():
                action = chance.choice(sorted(STORM))
                started = time.monotonic()
                # What one of them wants may be gone because of another.
                with suppress(CoreError, StorageError):
                    STORM[action](place)
                waits.append(time.monotonic() - started)
                # Nobody gets a turn by queueing for it, so a job among clients who
                # never pause could wait for hours on a slow server.
                time.sleep(chance.random() * (time.monotonic() - started) * CLIENTS)

        clients = [
            threading.Thread(target=client, args=(number,), daemon=True)
            for number in range(CLIENTS)
        ]
        for thread in clients:
            thread.start()
        try:
            chance = random.Random(f"{SEED}:jobs")
            for _ in range(1 if BACKEND == "PostgreSQL" else ROUNDS):
                chance.shuffle(jobs)
                for job, command, payload in jobs:
                    fresh = (
                        {} if job == "import a folder" else as_if_new(place, command)
                    )
                    place.submit(command, {**payload, **fresh})
                place.work()
        finally:
            stop.set()
            for thread in clients:
                thread.join(60)
        assert not any(thread.is_alive() for thread in clients)
        assert max(waits) < 60 and len(waits) > len(clients)
        reopen_stores(place)
        place.submit("storage.reconcile.apply", {})
        place.work()
        check_all(place)
        place.spoiled.clear()
        place.orphans_expected = True
        assert_in_order(place)
        assert_nothing_stale(runtime)


STORM = {name: act for name, act in ACTIONS.items() if name not in STOPPED | {"nobody"}}
# The first one makes the backups which the others then find.
STORMED = ["reconcile"]
STORMED += [job for job in JOBS if job not in ("reconcile", "bring back a lost file")]
