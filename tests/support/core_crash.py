"""Run an owning Core in its own process, stop it at a named step, and kill it.

The child serves HTTP and runs its own durable worker, as a hosted Core does. A
hold blocks the thread which reaches it and tells the parent, which can then look
at the catalogue through its own connection before killing the child. The parent
kills; the child never runs cleanup it would not get in a real crash.

This exercises process death. It says nothing about power loss.
"""

from __future__ import annotations

import json
import os
import re
import sqlite3
import subprocess
import sys
import threading
import time
from collections import Counter
from contextlib import closing, contextmanager
from pathlib import Path
from shutil import copyfile
from urllib.parse import urlsplit, urlunsplit
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
TOKEN = "core-crash-test"
WAIT = 120
SUBMIT = "workers.batch.submit"
SYNC = "workers.store-sync.record"
APPLY = "ingest.metadata.apply.start"

# Values which name a moment, a process or a random identity, not a book.
VOLATILE = re.compile(
    "timestamp|datestamp|created_ms|_ns$|uuid|unique_id|scratch|txid"
    "|fingerprint|job_id|intent_json"
)

# In the order one book's application passes them. Each counts its own visits, so
# a hold can wait for the second book, when the first is already durable.
DELIVERY_HOLDS = ("accepted", "delivered")
BEFORE_COMMIT_HOLDS = ("before_submit", "mid_book", "before_receipt", "before_commit")
AFTER_COMMIT_HOLDS = ("after_commit", "before_acknowledgement")
REPORT_HOLDS = ("mid_report", "after_report", "after_success")
# A synchronisation batch passes the same steps, but holds several files.
SYNC_BEFORE_COMMIT_HOLDS = (
    "before_submit",
    "mid_batch",
    "before_receipt",
    "before_commit",
)


# --- child -----------------------------------------------------------------------


def install_hold(point: str, visit: int, marker: Path) -> None:
    """Block the thread which reaches ``point`` for the ``visit``-th time, for good."""
    from LiuXin_alpha.core import workflow_delivery
    from LiuXin_alpha.core.claimed_work import ClaimedWork
    from LiuXin_alpha.core.worker_gateway import WorkerGateway
    from LiuXin_alpha.databases import command_journal, command_outbox
    from LiuXin_alpha.databases.connection_hooks import SQLiteCompletionConnection
    from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
        PostgresConnectionAdapter,
    )
    from LiuXin_alpha.ingest.embedded_metadata import applying
    from LiuXin_alpha.jobs.repository import JobRepository
    from LiuXin_alpha.storage.reconcile import file_registration
    from LiuXin_alpha.storage.storage_manager.mixins import ingest as storage_ingest

    lock = threading.Lock()
    seen = 0

    def reach(name: str) -> None:
        nonlocal seen
        if name != point:
            return
        with lock:
            seen += 1
            if seen != visit:
                return
        marker.touch()
        threading.Event().wait()

    def wrap(owner, name, *, before=None, after=None, when=lambda *a: True):
        original = getattr(owner, name)

        def wrapped(*args, **kwargs):
            selected = when(*args)
            if selected and before:
                reach(before)
            result = original(*args, **kwargs)
            if selected and after:
                reach(after)
            return result

        setattr(owner, name, wrapped)

    # Only a transaction holding a new worker receipt is the batch being applied.
    writing = threading.local()

    def is_batch(connection, command_id, operation, *rest):
        return operation in (SUBMIT, SYNC)

    wrap(command_journal, "insert", before="before_receipt", when=is_batch)
    insert = command_journal.insert

    def noted(connection, command_id, operation, *rest):
        insert(connection, command_id, operation, *rest)
        if operation in (SUBMIT, SYNC):
            writing.connection = connection

    command_journal.insert = noted
    for connection_type in (SQLiteCompletionConnection, PostgresConnectionAdapter):

        def commit(self, original=connection_type.commit):
            # The same thread also opens short connections, for schema checks.
            book = getattr(writing, "connection", None) is self
            if book:
                writing.connection = None
                reach("before_commit")
            original(self)
            if book:
                reach("after_commit")

        connection_type.commit = commit

    wrap(applying._BookWriter, "_attach_work_values", after="mid_book")
    for owner, name in (
        (storage_ingest.DigitalAssetIngestMixin, "register_observed_location"),
        (file_registration, "_register_file"),
    ):
        wrap(owner, name, after="mid_batch")
    wrap(
        WorkerGateway,
        "deliver",
        before="before_submit",
        after="before_acknowledgement",
        when=lambda gateway, command, *rest: command.name in (SUBMIT, SYNC),
    )
    # A job's own steps are named after what they ask of the owner.
    step = ClaimedWork.step

    def stepping(work, name, **arguments):
        reach(f"before {name}")
        answer = step(work, name, **arguments)
        reach(f"after {name}")
        return answer

    ClaimedWork.step = stepping
    wrap(workflow_delivery, "publish", before="accepted")
    wrap(command_outbox, "acknowledge", before="delivered")
    wrap(JobRepository, "mark_succeeded", before="after_report", after="after_success")
    write_report = applying.write_report

    def torn_report(report, path):
        if point == "mid_report":
            text = json.dumps(report.to_dict())
            Path(path).write_text(text[: len(text) // 2])
            reach("mid_report")
        return write_report(report, path)

    applying.write_report = torn_report


def child(path: str) -> None:
    """Own the configured catalogue until told to stop, or until the parent dies."""
    config = json.loads(Path(path).read_text())
    from LiuXin_alpha.core import CoreHttpDaemon
    from LiuXin_alpha.core.authorization import CoreTransportPolicy
    from LiuXin_alpha.core.factory import create_core

    if config["hold"]:
        install_hold(config["hold"], config["visit"], Path(config["held"]))
    with create_core(**config["options"]) as runtime:
        daemon = CoreHttpDaemon(runtime, policy=CoreTransportPolicy.trusted(TOKEN))
        daemon.start()
        ready = Path(config["ready"])
        ready.with_suffix(".tmp").write_text(daemon.base_url)
        ready.with_suffix(".tmp").replace(ready)
        if sys.stdin.readline().strip() != "stop":
            os._exit(70)  # The parent died; do not outlive the test.
        daemon.stop()


# --- parent ----------------------------------------------------------------------


def application_root() -> Path:
    """Locate the application other processes should import."""
    from tests.support.runtime_imports import application_import_root

    return application_import_root(ROOT)


class Owner:
    """One owning process, and clients of it."""

    def __init__(self, options, evidence: Path, *, hold=None, visit=1, gone=None):
        self._gone = gone  # Waits until nothing of a dead owner is left.
        self.name = f"owner-{uuid4().hex[:8]}-{hold or 'run'}"
        self.log = evidence / f"{self.name}.log"
        self._ready = evidence / f"{self.name}.endpoint"
        self._held = evidence / f"{self.name}.held"
        config = evidence / f"{self.name}.json"
        config.write_text(
            json.dumps(
                {
                    "options": options,
                    "hold": hold,
                    "visit": visit,
                    "held": str(self._held),
                    "ready": str(self._ready),
                }
            )
        )
        with self.log.open("w") as log:
            self.process = subprocess.Popen(
                [sys.executable, "-m", "tests.support.core_crash", str(config)],
                cwd=ROOT,
                stdin=subprocess.PIPE,
                stdout=log,
                stderr=subprocess.STDOUT,
                env={
                    **os.environ,
                    "PYTHONPATH": os.pathsep.join((str(application_root()), str(ROOT))),
                },
            )

    def _wait_for(self, path: Path, what: str) -> None:
        deadline = time.monotonic() + WAIT
        while not path.exists():
            code = self.process.poll()
            assert code is None, f"Owner exited {code}: {self.log.read_text()[-4000:]}"
            assert time.monotonic() < deadline, (
                f"Owner never {what}: {self.log.read_text()[-4000:]}"
            )
            time.sleep(0.01)

    def ready(self) -> Owner:
        self._wait_for(self._ready, "became ready")
        return self

    def wait_held(self) -> None:
        self._wait_for(self._held, "reached its hold")

    def client(self, *, timeout_seconds=60.0):
        from LiuXin_alpha.core.proxies.remote import RemoteCoreClient

        self.ready()
        return RemoteCoreClient(
            endpoint=self._ready.read_text(),
            bearer_token=TOKEN,
            timeout_seconds=timeout_seconds,
        )

    def kill(self) -> None:
        """End the process as a crash does: no cleanup, no unlock, no goodbye."""
        self._end()
        if self._gone is not None:
            self._gone()

    def _end(self) -> None:
        self.process.kill()
        self.process.wait(timeout=30)
        self.process.stdin.close()

    def stop(self) -> None:
        self.process.stdin.write(b"stop\n")
        self.process.stdin.close()
        code = self.process.wait(timeout=WAIT)
        assert code == 0, f"Owner exited {code}: {self.log.read_text()[-4000:]}"

    def __enter__(self):
        return self

    def __exit__(self, *_):
        if self.process.poll() is None:
            self._end()


class Library:
    """A disposable catalogue and ledger, seen through connections Core never sees."""

    def __init__(self, backend: str, root: Path, database: dict, ledger: Path):
        self.backend = backend
        self.root = root
        self.database = database
        self.ledger = ledger
        self.name: str | None = None  # The PostgreSQL database, when it is one.
        self.plan = root / "reviewed.json"
        self.report = root / "report.json"

    def options(self, **changes) -> dict:
        return {
            **self.database,
            "db_type": self.backend,
            "durable_job_path": str(self.ledger),
            "enable_maintenance": False,
            "cache_type": "schema_backed",
            **changes,
        }

    def owner(self, *, hold=None, visit=1, **changes) -> Owner:
        return Owner(
            self.options(**changes),
            self.root,
            hold=hold,
            visit=visit,
            gone=self.wait_until_free,
        )

    def wait_until_free(self) -> None:
        """
        Wait until a PostgreSQL server has noticed that the owner died.

        It only does so between statements. Until the last one ends, its connection keeps
        the catalogue's lock, and the next owner is rightly refused.
        """
        if self.backend != "PostgreSQL":
            return
        held = (
            "SELECT count(*) FROM pg_locks WHERE locktype='advisory' AND database="
            "(SELECT oid FROM pg_database WHERE datname=current_database())"
        )
        deadline = time.monotonic() + WAIT
        while self.rows(held) != [(0,)]:
            assert time.monotonic() < deadline, "The server never let go of the library"
            time.sleep(0.05)

    def connect(self):
        if self.backend == "PostgreSQL":
            from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
                connect_postgres,
            )

            return connect_postgres(
                self.database["database_metadata"], prompt_for_password=False
            )
        # Not mode=ro: after a kill, SQLite may first have to undo the dead
        # process's unfinished transaction, as the next owner would.
        return sqlite3.connect(self.database["database_path"], timeout=30)

    def rows(self, sql: str) -> list[tuple]:
        """Read committed rows only."""
        with closing(self.connect()) as connection:
            if self.backend == "PostgreSQL":
                with connection.cursor() as cursor:
                    cursor.execute(
                        "SET search_path TO "
                        f'"{self.database["database_metadata"]["schema"]}"'
                    )
                    cursor.execute(sql)
                    return [tuple(row) for row in cursor.fetchall()]
            return [tuple(row) for row in connection.execute(sql)]

    def tables(self) -> dict[str, list[str]]:
        """Name every base table and its columns."""
        if self.backend == "PostgreSQL":
            schema = self.database["database_metadata"]["schema"]
            found = self.rows(
                "SELECT c.table_name, c.column_name FROM information_schema.columns c "
                "JOIN information_schema.tables t USING (table_schema, table_name) "
                f"WHERE t.table_type='BASE TABLE' AND t.table_schema='{schema}' "
                "ORDER BY c.table_name, c.ordinal_position"
            )
        else:
            found = self.rows(
                "SELECT m.name, p.name FROM sqlite_master m "
                "JOIN pragma_table_info(m.name) p WHERE m.type='table' "
                "AND m.sql NOT LIKE 'CREATE VIRTUAL%' ORDER BY m.name, p.cid"
            )
        tables: dict[str, list[str]] = {}
        for table, column in found:
            tables.setdefault(table, []).append(column)
        return tables

    def dump(self) -> dict[str, Counter]:
        """Read every committed row of every table."""
        dumped = {}
        for table, columns in self.tables().items():
            names = ", ".join(f'"{column}"' for column in columns)
            dumped[table] = Counter(
                tuple(zip(columns, map(str, row), strict=True))
                for row in self.rows(f'SELECT {names} FROM "{table}"')
            )
        return dumped

    def counts(self) -> dict[str, int]:
        """Count committed rows in every table."""
        return {
            table: self.rows(f'SELECT count(*) FROM "{table}"')[0][0]
            for table in self.tables()
        }

    def canonical(self) -> dict[str, Counter]:
        """Read every committed value which does not depend on when or where it was made."""
        return {
            table: Counter(
                {
                    row: count
                    for row, count in Counter(
                        tuple(cell for cell in row if not VOLATILE.search(cell[0]))
                        for row in rows.elements()
                    ).items()
                }
            )
            for table, rows in self.dump().items()
            if table != "catalog_changes_metadata"
        }

    def books(self) -> list[tuple]:
        """Describe every Work through its links, without using identities.

        Ordered authors, tags, comment and, for each format, its publishers and the
        stored file its Item is attached to. A half-written book looks different.
        """

        def grouped(sql):
            found: dict[int, list] = {}
            for owner, *values in self.rows(sql):
                found.setdefault(owner, []).append(tuple(values))
            return found

        authors = grouped(
            "SELECT l.agent_work_link_work_id, a.agent_canonical_name, "
            "l.agent_work_link_type FROM agent_work_links l "
            "JOIN agents a ON a.agent_id=l.agent_work_link_agent_id "
            "ORDER BY l.agent_work_link_priority DESC"
        )
        tags = grouped(
            "SELECT l.tag_work_link_work_id, t.tag FROM tag_work_links l "
            "JOIN tags t ON t.tag_id=l.tag_work_link_tag_id"
        )
        comments = grouped(
            "SELECT l.comment_work_link_work_id, c.comment FROM comment_work_links l "
            "JOIN comments c ON c.comment_id=l.comment_work_link_comment_id"
        )
        publishers = grouped(
            "SELECT l.agent_manifestation_link_manifestation_id, "
            "a.agent_canonical_name FROM agent_manifestation_links l "
            "JOIN agents a ON a.agent_id=l.agent_manifestation_link_agent_id"
        )
        files = grouped(
            "SELECT i.item_manifestation_id, r.asset_replica_storage_key "
            "FROM items i JOIN digital_asset_item_links l "
            "ON l.digital_asset_item_link_item_id=i.item_id JOIN asset_replicas r "
            "ON r.asset_replica_digital_asset_id=l.digital_asset_item_link_digital_asset_id"
        )
        formats = grouped(
            "SELECT w.expression_work_link_work_id, "
            "m.expression_manifestation_link_manifestation_id "
            "FROM expression_work_links w JOIN expression_manifestation_links m ON "
            "m.expression_manifestation_link_expression_id=w.expression_work_link_expression_id"
        )
        return sorted(
            (
                title,
                tuple(authors.get(work, ())),
                tuple(sorted(tags.get(work, ()))),
                tuple(comments.get(work, ())),
                tuple(
                    sorted(
                        (
                            tuple(sorted(publishers.get(made, ()))),
                            tuple(sorted(files.get(made, ()))),
                        )
                        for (made,) in formats.get(work, ())
                    )
                ),
            )
            for work, title in self.rows("SELECT work_id, work_title FROM works")
        )

    def receipts(self, operation: str = SUBMIT) -> dict[str, dict]:
        """Read committed receipts by batch identity."""
        if "application_command_outcomes" not in self.tables():
            return {}
        return {
            identity: json.loads(outcome)
            for identity, outcome in self.rows(
                "SELECT command_id, outcome_json FROM application_command_outcomes "
                f"WHERE operation='{operation}'"
            )
        }

    def assert_sound(self) -> None:
        """Ask SQLite whether the file itself survived; PostgreSQL enforces its own."""
        if self.backend == "PostgreSQL":
            return
        from LiuXin_alpha.databases.search_functions import register_search_functions

        with closing(self.connect()) as connection:
            register_search_functions(connection)
            assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
            assert connection.execute("PRAGMA foreign_key_check").fetchall() == []

    def expire_leases(self) -> None:
        """Let a dead worker's lease run out now rather than after a minute."""
        with closing(sqlite3.connect(self.ledger, timeout=30)) as connection:
            with connection:
                connection.execute(
                    "UPDATE job_runs SET lease_expires_timestamp_ep_k=1 "
                    "WHERE state IN ('leased', 'running')"
                )

    def runs(self) -> list[dict]:
        with closing(sqlite3.connect(self.ledger, timeout=30)) as connection:
            connection.row_factory = sqlite3.Row
            return [
                dict(row)
                for row in connection.execute("SELECT * FROM job_runs ORDER BY 1")
            ]


def books_folder(folder: Path, count: int) -> Path:
    """Write small books which share names, so later books reuse earlier rows."""
    from tests.support.embedded_metadata_books import epub_bytes, fb2_bytes

    folder.mkdir(parents=True)
    for number in range(count):
        authors = [f"Shared Author{number % 3}", f"Only Author{number}"]
        (folder / f"book_{number:03}.epub").write_bytes(
            epub_bytes(
                f"Crash Book {number:03}",
                authors,
                tags=["Everywhere", f"Tag{number % 4}"],
                publisher="One Press",
                description=f"<p>About book {number:03}.</p>",
            )
        )
        if number % 4 == 1:
            (folder / f"book_{number:03}.fb2").write_bytes(
                fb2_bytes(
                    f"Crash Book {number:03}",
                    [tuple(author.split(" ")) for author in authors],
                )
            )
    return folder


def build_library(backend: str, root: Path, books: Path, database: dict) -> Library:
    """Create a catalogue, register ``books`` as a Store and review a plan for it."""
    from LiuXin_alpha.core.library_services import LibraryServices
    from LiuXin_alpha.ingest.embedded_metadata import plan_store_metadata, write_plan
    from tests.support.embedded_metadata_books import plan_source

    library = Library(backend, root, database, root / "jobs.sqlite")
    with LibraryServices.open(
        **database,
        db_type=backend,
        create=True,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as services:
        services.library.register_unmanaged_disk(
            disk_path=str(books),
            store_name="crash books",
            follow_symlinks=False,
            attach_store_links=True,
            refresh_storage_manager=False,
        )
    with LibraryServices.open(
        **database,
        db_type=backend,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as services:
        plan = plan_store_metadata(
            plan_source(services),
        )
    write_plan(plan, library.plan)
    return library


@contextmanager
def _postgres_server(url: str):
    """Yield a cursor able to create and drop whole databases."""
    import psycopg2

    connection = psycopg2.connect(url)
    try:
        connection.autocommit = True
        with connection.cursor() as cursor:
            yield cursor
    finally:
        connection.close()


@contextmanager
def disposable_database(url: str, template: str | None = None):
    """Create a private PostgreSQL database, optionally as a copy, and drop it after.

    Only the random name made here is ever dropped, never the configured database.
    """
    name = "liuxin_crash_" + uuid4().hex
    with _postgres_server(url) as cursor:
        cursor.execute(
            f'CREATE DATABASE "{name}"'
            + (f' TEMPLATE "{template}"' if template is not None else "")
        )
    try:
        yield name, urlunsplit(urlsplit(url)._replace(path="/" + name))
    finally:
        with _postgres_server(url) as cursor:
            cursor.execute(f'DROP DATABASE "{name}" WITH (FORCE)')


@contextmanager
def library_template(backend: str, root: Path, books: int):
    """Prepare one catalogue which tests copy, so each starts from the same state."""
    folder = books_folder(root / "books", books)
    if backend != "PostgreSQL":
        yield build_library(
            backend, root, folder, {"database_path": str(root / "library.sqlite")}
        )
        return
    with disposable_database(os.environ["LIUXIN_TEST_POSTGRES_URL"]) as (name, url):
        library = build_library(
            backend,
            root,
            folder,
            {"database_metadata": {"postgres_url": url, "schema": "library"}},
        )
        library.name = name
        yield library


@contextmanager
def library_copy(template: Library, root: Path):
    """Give one test its own copy of the prepared catalogue and its plan."""
    root.mkdir(parents=True, exist_ok=True)
    if template.backend != "PostgreSQL":
        path = root / "library.sqlite"
        copyfile(template.database["database_path"], path)
        library = Library(
            template.backend, root, {"database_path": str(path)}, root / "jobs.sqlite"
        )
        copyfile(template.plan, library.plan)
        yield library
        return
    with disposable_database(os.environ["LIUXIN_TEST_POSTGRES_URL"], template.name) as (
        name,
        url,
    ):
        library = Library(
            template.backend,
            root,
            {"database_metadata": {"postgres_url": url, "schema": "library"}},
            root / "jobs.sqlite",
        )
        library.name = name
        copyfile(template.plan, library.plan)
        yield library


if __name__ == "__main__":
    child(sys.argv[1])
