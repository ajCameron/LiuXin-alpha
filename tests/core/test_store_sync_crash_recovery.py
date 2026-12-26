"""Kill the owning process while a job uses it, and prove no work is lost or repeated.

Scans come first: one case reads a real folder; the other crawls a real local web server
with the native HTML reader. Folder copies and saved backups follow. The owner, its worker and its HTTP server run in another process, which
``tests/support/core_crash.py`` stops at a named step. Run through
``scripts/run_core_torture_tests.py --scope sync``.
"""

import hashlib
import random
import shutil
import threading
import time
from collections import Counter
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import uuid4

import pytest

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.core.store_sync_workflow import MAX_FILES
from tests.core.test_core_crash_recovery import (
    BACKEND,
    ROUNDS,
    SEED,
    assert_cache_matches,
    finished,
    patiently,
    retry,
)
from tests.core.test_core_crash_recovery import library as library
from tests.core.test_core_crash_recovery import pytestmark as pytestmark
from tests.core.test_core_crash_recovery import template as template
from tests.core.test_store_sync_workflow import KINDS, OPTIONS
from tests.support.core_crash import (
    AFTER_COMMIT_HOLDS,
    SYNC,
    SYNC_BEFORE_COMMIT_HOLDS,
)

FILES = 2 * MAX_FILES + 3
STORM_FILES = 40 * MAX_FILES
SYNCHRONISE = "synchronise"


class Source:
    """A Store to scan, and what the catalogue should say about it afterwards."""

    def __init__(self, mode, root, names):
        self.mode, self.root, self.names = mode, root, names

    def start(self, client, identity=SYNCHRONISE):
        command = CoreCommand(
            "sync.store.start",
            {
                "sync_kwargs": {
                    **OPTIONS,
                    "mode": self.mode,
                    "store_root_uri": self.root,
                    "store_kind": KINDS[self.mode],
                    "max_http_requests_per_hour": 3_600_000.0,
                }
            },
            command_id=identity,
        )
        return patiently(lambda: client.execute_command(command)).result

    def recorded(self, library):
        """Read committed files of this Store, with what identifies their contents."""
        if self.mode == "local":
            return Counter(
                library.rows(
                    "SELECT r.asset_replica_storage_key, a.digital_asset_size_bytes "
                    "FROM asset_replicas r JOIN digital_assets a ON "
                    "a.digital_asset_id=r.asset_replica_digital_asset_id "
                    "JOIN stores s ON s.store_id=r.asset_replica_store_id "
                    "WHERE s.store_name='Shelf'"
                )
            )
        return Counter(
            library.rows(
                "SELECT f.file_storage_key, count(l.file_store_link_id) FROM files f "
                "JOIN stores s ON s.store_id=f.file_store_id "
                "LEFT JOIN file_store_links l ON l.file_store_link_file_id=f.file_id "
                "WHERE s.store_name='Shelf' GROUP BY f.file_id, f.file_storage_key"
            )
        )

    def expected(self, count=None):
        """Name the first files a scan records, as ``recorded`` reads them."""
        return Counter(
            (name, len(name) if self.mode == "local" else 1)
            for name in self.names[:count]
        )

    def assert_complete_with_copies(self, library):
        library.assert_sound()
        assert self.recorded(library) == self.expected()
        stores = library.rows("SELECT store_id FROM stores WHERE store_name='Shelf'")
        assert len(stores) == 1

    def assert_complete(self, library):
        self.assert_complete_with_copies(library)
        if self.mode == "local":
            # An Asset nothing refers to would be half of a file.
            assets = library.rows("SELECT count(*) FROM digital_assets")
            assert assets == library.rows("SELECT count(*) FROM asset_replicas")


@contextmanager
def source(mode, root, count):
    names = [f"shelf{number // 50}/file{number:04}.epub" for number in range(count)]
    if mode == "local":
        for name in names:
            (root / name).parent.mkdir(parents=True, exist_ok=True)
            (root / name).write_bytes(name.encode())
        yield Source(mode, str(root), names)
        return

    page = "".join(f'<a href="{name}">book</a>' for name in names).encode()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            found = self.path == "/library/"
            self.send_response(200 if found else 404)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(page) if found else 0))
            self.end_headers()
            self.wfile.write(page if found else b"")

        def log_message(self, *_):
            pass

    with ThreadingHTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            yield Source(mode, f"http://127.0.0.1:{server.server_port}/library/", names)
        finally:
            server.shutdown()


# A PostgreSQL catalogue has no files table, so only local Stores can be synchronised.
@pytest.fixture(params=("local",) if BACKEND == "PostgreSQL" else ("local", "native"))
def shelf(request, tmp_path):
    with source(request.param, tmp_path / "shelf", FILES) as made:
        yield made


def report_of(outcome):
    """Read a finished job's report without the times of this attempt."""
    return {
        key: value
        for key, value in outcome["execution"]["result"].items()
        if not any(part in key for part in ("duration", "timestamp", "uuid"))
    }


HOLDS = [
    # The first batch is durable; the second is caught at each step in turn. A
    # file is a step of its own, so this stops half-way through that batch.
    *(
        (hold, MAX_FILES + 5 if hold == "mid_batch" else 2, MAX_FILES)
        for hold in SYNC_BEFORE_COMMIT_HOLDS
    ),
    *((hold, 2, 2 * MAX_FILES) for hold in AFTER_COMMIT_HOLDS),
    ("after_success", 1, FILES),
]


@pytest.mark.parametrize("hold,visit,durable", HOLDS, ids=[hold for hold, *_ in HOLDS])
def test_killed_owner_leaves_whole_batches_and_continues_after_them(
    library, shelf, hold, visit, durable
):
    with library.owner(hold=hold, visit=visit) as owner:
        shelf.start(owner.client())
        owner.wait_held()
        # From outside the process: whole batches, each with a receipt, or nothing.
        assert shelf.recorded(library) == shelf.expected(durable)
        before = library.receipts(SYNC)
        assert len(before) == -(-durable // MAX_FILES)
        owner.kill()
    assert shelf.recorded(library) == shelf.expected(durable)
    assert library.receipts(SYNC) == before
    library.expire_leases()

    with library.owner() as owner:
        client = owner.client()
        shelf.start(client)
        outcome = finished(client, SYNCHRONISE)
        assert outcome["job_state"] == "succeeded", outcome
        report = report_of(outcome)
        assert_cache_matches(client, library)
        owner.stop()

    shelf.assert_complete(library)
    after = library.receipts(SYNC)
    assert {identity: after[identity] for identity in before} == before
    assert len(after) == 3
    # The interrupted attempt's work is counted as this sync's, because it was.
    inserted = "inserted_replicas" if shelf.mode == "local" else "inserted_files"
    assert report[inserted] == FILES and report["errors"] == []
    states = [run["state"] for run in library.runs()]
    assert states == (
        ["succeeded"] if hold == "after_success" else ["aborted", "succeeded"]
    )


def test_random_kills_finish_with_every_file_once(library, tmp_path):
    """Kill the owner at random moments of a long sync, while clients browse it."""
    chance = random.Random(SEED)
    with source("local", tmp_path / "shelf", STORM_FILES) as shelf:
        grown = [0]
        for number in range(ROUNDS):
            with library.owner() as owner:
                client = owner.client()
                if not number:
                    shelf.start(client)
                stopped, errors = threading.Event(), []

                def browse(owner=owner, stopped=stopped, errors=errors):
                    mine = owner.client()
                    while not stopped.is_set():
                        try:
                            mine.query("metadata.search", {"limit": 5})
                        except RemoteProxyError as error:
                            # Only the kill may break a connection; it sets this first.
                            if error.code != "capacity_exhausted" and not stopped.wait(
                                0.5
                            ):
                                errors.append(error)
                                return

                threads = [
                    threading.Thread(target=browse, daemon=True) for _ in range(3)
                ]
                for thread in threads:
                    thread.start()
                time.sleep(chance.uniform(0.3, 2.5))
                stopped.set()
                owner.kill()
                for thread in threads:
                    thread.join(30)
                assert not errors, errors
            recorded = shelf.recorded(library)
            count = recorded.total()
            assert recorded == shelf.expected(count)
            assert count % MAX_FILES == 0 or count == STORM_FILES
            assert len(library.receipts(SYNC)) * MAX_FILES == count
            assert count >= grown[-1]
            grown.append(count)
            library.assert_sound()
            library.expire_leases()

        with library.owner() as owner:
            client = owner.client()
            while (outcome := finished(client, SYNCHRONISE))["job_state"] == "held":
                retry(client, outcome["current_job_id"])
            assert outcome["job_state"] == "succeeded", outcome
            assert report_of(outcome)["inserted_replicas"] == STORM_FILES
            # A new sync of the same folder finds nothing to do and writes nothing.
            receipts = library.receipts(SYNC)
            shelf.start(client, "tomorrow")
            again = report_of(finished(client, "tomorrow"))
            assert again["reused_replicas"] == STORM_FILES
            assert library.receipts(SYNC) == receipts
            owner.stop()
        shelf.assert_complete(library)


def test_two_syncs_of_one_store_and_an_import_share_the_owner(library, tmp_path):
    """Different jobs fill one catalogue at once; neither duplicates nor blocks."""
    from tests.core.test_core_crash_recovery import apply_command

    with source("local", tmp_path / "shelf", FILES) as shelf:
        with library.owner() as owner:
            client = owner.client()
            shelf.start(client, "one")
            client.execute_command(apply_command(library))
            shelf.start(client, "two")
            reports = []
            for identity in ("one", "two"):
                outcome = finished(client, identity)
                assert outcome["job_state"] == "succeeded", outcome
                reports.append(report_of(outcome))
            assert finished(client)["job_state"] == "succeeded"
            assert sum(report["inserted_replicas"] for report in reports) == FILES
            assert sum(report["reused_replicas"] for report in reports) == FILES
            assert_cache_matches(client, library)
            owner.stop()
        shelf.assert_complete(library)
        assert len(library.books()) == 3


def test_remote_store_needs_a_files_table_and_is_refused_before_a_crawl(
    library, tmp_path
):
    with source("native", tmp_path / "shelf", FILES) as shelf:
        with library.owner() as owner:
            client = owner.client()
            shelf.start(client)
            outcome = finished(client, SYNCHRONISE)
            owner.stop()
        if BACKEND == "PostgreSQL":
            assert outcome["job_state"] == "failed"
            assert "no files table" in library.runs()[-1]["error_text"]
            stores = library.rows(
                "SELECT store_id FROM stores WHERE store_name='Shelf'"
            )
            assert stores == []
        else:
            assert outcome["job_state"] == "succeeded", outcome
            shelf.assert_complete(library)


# --- folder copies and backups ---------------------------------------------------------


def follow(library, client, identity, *, state="succeeded"):
    outcome = finished(client, identity)
    assert outcome["job_state"] == state, (outcome, library.runs()[-1]["error_text"])
    return outcome


@pytest.mark.parametrize(
    "hold,visit,recorded",
    (
        ("after copies.destination", 1, 0),
        ("before copies.record", 5, 4),  # Copied, checked, and not yet known.
        ("after copies.record", 5, 5),
        ("before copies.plan", 12, 11),
    ),
)
def test_killed_folder_import_makes_every_copy_once(
    library, tmp_path, hold, visit, recorded
):
    managed = tmp_path / "managed"

    def copies():
        return library.rows(
            "SELECT r.asset_replica_storage_key, r.asset_replica_presence_status "
            "FROM asset_replicas r JOIN stores s ON s.store_id=r.asset_replica_store_id "
            "WHERE s.store_name='Managed'"
        )

    with source("local", tmp_path / "shelf", FILES) as shelf:

        def start(client):
            payload = {
                "disk_path": shelf.root,
                "store_name": "Shelf",
                "folder_options": {"copy_root": str(managed), "copy_name": "Managed"},
            }
            command = CoreCommand("ingest.disk.start", payload, command_id="import")
            patiently(lambda: client.execute_command(command))

        with library.owner(hold=hold, visit=visit) as owner:
            start(owner.client())
            owner.wait_held()
            assert len(copies()) == recorded
            owner.kill()
        library.expire_leases()
        with library.owner() as owner:
            client = owner.client()
            start(client)
            report = follow(library, client, "import")["execution"]["result"]
            assert_cache_matches(client, library)
            owner.stop()
        shelf.assert_complete_with_copies(library)
        assert report["errors"] == []
        assert report["inserted_replicas"] == FILES
        assert report["reused_copies"] == recorded
        assert report["copied_assets"] == FILES - recorded
        assert len(copies()) == len(set(copies())) == FILES
        assert {status for _, status in copies()} == {"verified"}
        contents = [path.read_bytes() for path in managed.rglob("*") if path.is_file()]
        assert sorted(contents) == sorted(name.encode() for name in shelf.names)


# A PostgreSQL catalogue has no table for what an archive contains, so a saved backup is
# refused there before any archive is built.
BACKUP_HOLDS = (
    (("after backup.load", 0, False),)
    if BACKEND == "PostgreSQL"
    else (
        ("before backup.prepare", 1, False),
        ("after backup.prepare", 1, False),
        ("before backup.save", 2, False),
        ("after backup.save", 2, False),
        # The archive exists and nothing says who made it, so a person decides.
        ("before backup.save", 4, True),
        ("after backup.save", 4, False),
        ("before backup.finish", 1, False),
        ("after backup.finish", 1, False),
    )
)


@pytest.mark.skipif(shutil.which("mksquashfs") is None, reason="needs squashfs-tools")
@pytest.mark.parametrize("hold,visit,held", BACKUP_HOLDS)
def test_killed_backup_continues_from_its_saved_progress(
    library, tmp_path, hold, visit, held
):
    archive, sources = tmp_path / "nightly.sqsh", []
    for name in "abc":
        path = tmp_path / f"{name}.epub"
        path.write_bytes(name.encode() * 1000)
        sources.append(
            {
                "source_kind": "local_path",
                "source_identifier": str(path),
                "archive_path": path.name,
                "expected_size": 1000,
                "expected_digest": {
                    "algorithm": "sha256",
                    "value": hashlib.sha256(path.read_bytes()).hexdigest(),
                },
            }
        )
    with library.owner(hold=hold, visit=visit) as owner:
        client = owner.client()
        saved = client.command(
            "backup.workflow.save",
            {
                "workflow_spec": {
                    "workflow_name": "nightly",
                    "workflow_kind": "squashfs_pack",
                    "output_target": str(archive),
                    "staging_target": str(tmp_path / "stage"),
                    "sources": sources,
                }
            },
        )
        start = CoreCommand(
            "backup.workflow.start",
            {"workflow_id": saved["workflow_id"]},
            command_id="backup",
        )
        client.execute_command(start)
        if not visit:
            follow(library, client, "backup", state="failed")
            assert "what an archive contains" in library.runs()[-1]["error_text"]
            assert not archive.exists() and not (tmp_path / "stage").exists()
            owner.stop()
            return
        owner.wait_held()
        owner.kill()
    library.expire_leases()
    with library.owner() as owner:
        client = owner.client()
        if held:
            waiting = follow(library, client, "backup", state="held")
            assert archive.is_file()
            archive.unlink()
            retry(client, waiting["current_job_id"])
        result = follow(library, client, "backup")["execution"]["result"]
        assert result["registered_output"]["presence_links_created"] == 3
        assert result["state"]["staged_source_count"] == 3
        owner.stop()
    library.assert_sound()
    assert archive.is_file()
    assert library.rows(
        "SELECT backup_workflow_state_status FROM backup_workflow_state"
    ) == [("complete",)]
    stores = library.rows("SELECT store_id FROM stores WHERE store_name='nightly'")
    assert len(stores) == 1
    assert len(library.rows("SELECT * FROM backup_presence_links")) == 3
    assert len(library.rows("SELECT * FROM backup_workflow_outputs")) == 1


# Publishing needs the files table too.
PUBLISH_HOLDS = (
    ((None, False),)
    if BACKEND == "PostgreSQL"
    else (
        ("after publish.declare", True),
        ("before publish.record", True),
        # The archive is recorded, so only its Replicas can be missing.
        ("after publish.record", False),
        ("before publish.adopt", False),
        ("after publish.adopt", False),
    )
)


@pytest.mark.skipif(shutil.which("mksquashfs") is None, reason="needs squashfs-tools")
@pytest.mark.parametrize("hold,held", PUBLISH_HOLDS)
def test_killed_publication_registers_its_archive_once(library, tmp_path, hold, held):
    archive, root = tmp_path / "pack.sqsh", tmp_path / "legacy"
    root.mkdir()
    for name in "abc":
        (root / f"{name}.epub").write_bytes(name.encode() * 1000)
    with library.owner(hold=hold) as owner:
        client = owner.client()

        def publish(files):
            client.execute_command(
                CoreCommand(
                    "backup.squashfs.publish-files.start",
                    {"file_ids": files, "archive": str(archive), "store_name": "Pack"},
                    command_id="publish",
                )
            )

        if hold is None:
            publish([1])
            follow(library, client, "publish", state="failed")
            assert "missing required tables" in library.runs()[-1]["error_text"]
            assert not archive.exists()
            assert library.rows("SELECT * FROM stores WHERE store_name='Pack'") == []
            owner.stop()
            return

        def insert(table, values):
            made = client.command(
                "admin.row.create", {"table": table, "values": values}
            )
            return made["record"]["row_id"]

        store = insert(
            "stores",
            {
                "store_name": "Legacy",
                "store_uuid": str(uuid4()),
                "store_kind": "on_disk_existing_managed_drive",
                "store_root_uri": str(root),
                "store_access_protocol": "file",
            },
        )
        files = [
            insert(
                "files",
                {
                    "file_store_id": store,
                    "file_storage_key": f"{name}.epub",
                    "file_name": f"{name}.epub",
                    "file_size_bytes": 1000,
                },
            )
            for name in "abc"
        ]
        publish(files)
        owner.wait_held()
        owner.kill()
    library.expire_leases()
    with library.owner() as owner:
        client = owner.client()
        if held:
            waiting = follow(library, client, "publish", state="held")
            archive.unlink(missing_ok=True)
            retry(client, waiting["current_job_id"])
        assert follow(library, client, "publish")["execution"]["result"]["errors"] == []
        owner.stop()
    library.assert_sound()
    assert library.rows("SELECT store_kind FROM stores WHERE store_name='Pack'") == [
        ("squashfs_readonly",)
    ]
    copies = library.rows(
        "SELECT s.store_name, r.asset_replica_storage_key FROM asset_replicas r "
        "JOIN stores s ON s.store_id=r.asset_replica_store_id "
        "WHERE s.store_name IN ('Pack', 'Legacy')"
    )
    assert sorted(copies) == sorted(
        (store, f"{name}.epub") for store in ("Legacy", "Pack") for name in "abc"
    )
    rows = library.rows(
        "SELECT f.file_storage_key FROM files f JOIN stores s ON "
        "s.store_id=f.file_store_id WHERE s.store_name='Pack'"
    )
    assert sorted(rows) == [("a.epub",), ("b.epub",), ("c.epub",)]
