"""Keep fixed what the first end-to-end run (``scripts/run_end_to_end.py``) found broken.

Each case uses a real catalogue and, where websites matter, a real web server which counts
its requests. The faults needed several jobs in a row, so no narrower test had met them.
"""

import threading
import time
from collections import Counter
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from shutil import copyfile, which

import pytest

from LiuXin_alpha.core import durable_jobs
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.program_services import browse_rows
from LiuXin_alpha.databases.database_driver_plugins.SQL.databasedriver import (
    metadata_mixin,
)
from LiuXin_alpha.ingest.web.models import WebIngestOptions
from LiuXin_alpha.ingest.web.repository import WebIngestRepository
from tests.core.test_store_sync_workflow import KINDS, OPTIONS

BOOKS = 30


@pytest.fixture(scope="module")
def empty_catalogue(tmp_path_factory):
    path = tmp_path_factory.mktemp("template") / "library.sqlite"
    create_core(database_path=path, create=True, enable_maintenance=False).shutdown()
    return path


@pytest.fixture
def opened(empty_catalogue, tmp_path):
    """Open the same catalogue again and again, closing it each time."""
    cores, path = [], tmp_path / "library.sqlite"
    copyfile(empty_catalogue, path)

    def open_core(**options):
        while cores:
            cores.pop().shutdown()
        cores.append(
            create_core(
                database_path=path, create=False, enable_maintenance=False, **options
            )
        )
        return cores[0]

    yield open_core
    while cores:
        cores.pop().shutdown()


@pytest.fixture
def website(tmp_path):
    """Serve some books in two folders; count what is asked for, and allow going offline."""
    root, asked = tmp_path / "site", Counter()
    for number in range(BOOKS):
        folder = root / f"shelf{number % 2}"
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"{number}.epub").write_bytes(b"%d" % number)

    class Handler(SimpleHTTPRequestHandler):
        def log_message(self, *_):
            pass

        def parse_request(self):
            asked["requests"] += 1
            return super().parse_request()

    server = ThreadingHTTPServer(("127.0.0.1", 0), partial(Handler, directory=root))
    threading.Thread(target=server.serve_forever, daemon=True).start()
    server.asked, server.stopped = asked, False

    def stop():
        if not server.stopped:
            server.stopped = True
            server.shutdown()
            server.server_close()

    server.stop = stop
    yield server
    stop()


def finish(core, name, payload):
    """Run one job and return its execution."""
    accepted = core.command(name, payload, command_id=f"{name}-{time.monotonic_ns()}")
    job = accepted["job_id"]
    while job is None:
        time.sleep(0.02)
        identity = accepted["command_id"]
        job = core.query("commands.outcome", {"command_id": identity})["job_id"]
    return core.query("jobs.result", {"job_id": job, "timeout_s": 60})["execution"]


def synchronise(core, website, mode):
    execution = finish(
        core,
        "sync.store.start",
        {
            "sync_kwargs": {
                **OPTIONS,
                "mode": mode,
                "store_root_uri": f"http://127.0.0.1:{website.server_port}/",
                "store_kind": KINDS[mode],
                "crawler_max_depth": 3,
                "max_http_requests_per_hour": 3_600_000.0,
            }
        },
    )
    assert execution["ok"], execution
    assert execution["result"]["inserted_files"] == BOOKS


@pytest.mark.parametrize("cache", ["schema_backed", "numpy_vectorized"])
def test_a_library_opens_again_after_a_web_ingest(opened, cache):
    """Its records have text identities, which no cache can hold."""
    core = opened()
    repository = WebIngestRepository(core.library.db)
    root = "https://example.test/books/"
    repository.observe(root, root + "one.epub")
    repository.new_run(WebIngestOptions(root_url=root))

    core = opened(cache_type=cache)
    assert "remote_files" not in core.cache.table_columns()
    assert "works" in core.cache.table_columns()
    rows = core.services.read_source.get_all_rows("remote_files")
    assert [row["remote_file_url"] for row in rows] == [root + "one.epub"]
    # Changes to such a table must not upset a cache which is already open either.
    WebIngestRepository(core.library.db).observe(root, root + "two.epub")
    core.services.reconcile({"source": "test"})
    assert core.query("browse.works", {})["total_count"] == 0


@pytest.mark.parametrize("mode", ["native", "wget"])
def test_starting_a_website_store_does_not_crawl_it(opened, website, mode):
    """A Store starts with its library and with many jobs, so it may only ask if it is up."""
    if mode == "wget" and which("wget") is None:
        pytest.skip("wget is not installed")
    synchronise(opened(), website, mode)

    website.asked.clear()
    core = opened(storage_startup_on_add=True)
    report = core.library.db.storage_bootstrap_report
    assert report.ok and report.loaded_stores == 1
    assert 1 <= website.asked["requests"] <= 2

    website.asked.clear()
    assert finish(core, "storage.audit.start", {"limit": 1})["ok"]
    assert 1 <= website.asked["requests"] <= 2

    # Asking for the Store's condition still counts what it holds.
    [store] = core.library.storage.iter_stores()
    assert store.status(refresh=True).object_count == BOOKS


@pytest.mark.skipif(which("wget") is None, reason="wget is not installed")
def test_a_wget_crawl_leaves_no_folders_behind(opened, website, tmp_path, monkeypatch):
    """Even a spider makes a folder for each one it visits."""
    started_in = tmp_path / "started-in"
    started_in.mkdir()
    monkeypatch.chdir(started_in)
    synchronise(opened(), website, "wget")
    assert list(started_in.iterdir()) == []


def test_an_offline_store_does_not_stop_an_audit_of_the_others(
    opened, website, tmp_path
):
    synchronise(opened(), website, "native")
    core = opened()
    folder = tmp_path / "kept"
    folder.mkdir()
    storage = core.library.storage
    kept = storage.add_store("Kept", "filesystem", folder, read_only=False)
    storage.ingest_bytes(b"kept", preferred_store_ref=kept.store_uuid)

    website.stop()
    execution = finish(core, "storage.audit.start", {"limit": 10})
    assert execution["ok"], execution
    assert execution["result"]["checked"] == execution["result"]["healthy"] == 1


def test_a_worker_takes_a_job_as_soon_as_it_is_accepted(opened):
    """It used to wait for the worker's next look. Nobody wakes it for that one.

    A slow machine may take a second or two, but the next look is a minute away.
    """
    assert durable_jobs.OUTBOX_CHECK_SECONDS >= 60
    core = opened()
    for number in range(3):
        identity = f"vacuum-{number}"
        started = time.monotonic()
        core.command("database.vacuum", {}, command_id=identity)
        while (
            core.query("commands.outcome", {"command_id": identity})["job_id"] is None
        ):
            assert time.monotonic() - started < 10
            time.sleep(0.02)


def test_a_catalogue_can_be_vacuumed(opened, tmp_path):
    core = opened()
    database = core.library.db
    languages = database.get_record_count("languages")
    note = database.macros.insert_row("notes", {"note": "x" * 5_000_000})
    database.macros.delete_row("notes", note)
    path = tmp_path / "library.sqlite"
    grown = path.stat().st_size

    execution = finish(core, "database.vacuum", {})

    assert execution["ok"], execution
    assert path.stat().st_size < grown
    assert database.get_record_count("languages") == languages > 0


def test_a_page_of_works_reads_its_relations_together(opened, monkeypatch):
    """With a cache, each Work once cost several reads of the entire schema."""
    core = opened()
    for number in range(12):
        core.library.db.macros.insert_row("works", {"work_title": f"Work {number:02}"})
    plain = core.query("browse.works", {})

    core = opened(cache_type="schema_backed")
    monkeypatch.setattr(browse_rows, "_ranked_candidates", None)  # Must not be needed.
    page = core.query("browse.works", {})
    assert [record["title"] for record in page["records"]] == [
        f"Work {number:02}" for number in range(12)
    ]
    assert page == plain


def test_one_schema_read_serves_every_table(opened, monkeypatch):
    core = opened(cache_type="schema_backed")
    source = core.services.read_source
    row = {"work_id": 1, "work_title": "A"}
    expected = sorted(browse_rows._ranked_candidates(core, row))

    monkeypatch.setattr(type(source), "get_column_headings", None)
    assert sorted(browse_rows._ranked_candidates(core, row)) == expected
    assert ("works", 1) in {(table, identity) for _, table, identity in expected}


def test_a_query_checks_the_schema_once(opened, monkeypatch):
    """Each cached row once checked it again, so searches slowed as a library grew."""
    core = opened(cache_type="schema_backed")
    database = core.library.db
    checks, driver = [], type(database.driver)
    lookup = driver.direct_get_schema_version
    asking = threading.get_ident()

    def counted(self):
        # The counter is only read where no earlier answer is known.
        known = metadata_mixin._known_versions.get()
        # Another test's library may still be closing in the background, and this one's
        # worker may be looking for jobs.
        if (
            self is database.driver
            and threading.get_ident() == asking
            and (known is None or id(self) not in known)
        ):
            checks.append(self)
        return lookup(self)

    for number in range(20):
        database.macros.insert_row("works", {"work_title": f"Work {number:02}"})
    core.services.reconcile({"source": "test"})
    monkeypatch.setattr(driver, "direct_get_schema_version", counted)

    assert core.query("browse.works", {})["total_count"] == 20
    assert core.query("metadata.search", {"query": "Work"})["total_count"] == 20
    assert len(checks) <= 2

    # A change made between queries, or within one, is still seen.
    database.driver.conn.execute("CREATE TABLE extras (extra_id INTEGER PRIMARY KEY)")
    with database.driver.schema_lookup_scope():
        assert "extras" in database.driver.direct_get_tables()
        database.driver.conn.execute("DROP TABLE extras")
        assert "extras" not in database.driver.direct_get_tables(force_refresh=True)
