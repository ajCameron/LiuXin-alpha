"""Synchronise Stores through the owning Core, and compare with doing it directly.

Real files and real catalogues; only the network is replaced. Process death is in
``test_core_crash_recovery.py``.
"""

import hashlib
import json
import sqlite3
from contextlib import closing, nullcontext
from dataclasses import asdict, replace
from shutil import copyfile
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import store_sync_workflow as syncing
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.store_sync_workflow import (
    BEGIN_ROUTE,
    MAX_FACT_BYTES,
    MAX_FILES,
    MODES,
    RECORD_ROUTE,
    FoundFilesBatch,
)
from LiuXin_alpha.core.worker_gateway import WorkerClaim, WorkerGateway
from LiuXin_alpha.core.workflow_delivery import WorkflowHandler, publish
from LiuXin_alpha.core.workflow_jobs import run_sync_store_job
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.worker import JobWorker
from LiuXin_alpha.storage.reconcile.file_registration import FoundFile
from tests.core.test_metadata_workflow_boundary import public_client

REMOTE = "https://example.com/library/"
NAMES = [f"shelf{number % 3}/book{number:02}.epub" for number in range(23)]
# Row values which name a moment or a random identity.
UNSTABLE = ("timestamp", "datestamp", "uuid", "_id", "scratch", "revision")
KINDS = {
    "local": "on_disk_existing_unmanaged_drive",
    "rclone": "rclone_http_readonly",
    "wget": "wget_html_readonly",
    "native": "native_html_readonly",
}
OPTIONS = {
    "store_name": "Shelf",
    "source_label": "sync-test",
    "ebook_extensions": ["epub"],
    "compute_hash": True,
    "capture_hashes": False,
    "follow_symlinks": False,
    "attach_store_links": True,
    "refresh_storage_manager": True,
    "max_http_requests_per_hour": None,
    "rclone_args": (),
    "crawler_recurse": True,
    "crawler_max_depth": 1,
    "crawler_timeout_s": None,
    "crawler_no_parent": True,
    "crawler_span_hosts": False,
    "crawler_respect_robots": False,
    "crawler_user_agent": None,
    "wget_no_verbose": True,
    "wget_args": (),
    "progress_output": False,
}


@pytest.fixture
def folder(tmp_path):
    root = tmp_path / "books"
    for name in NAMES:
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_bytes(name.encode())
    (root / "notes.xyz").write_text("not a book")
    return root


@pytest.fixture
def remote(monkeypatch):
    """Serve ``NAMES`` to each remote scanner, without a network."""
    from LiuXin_alpha.storage.store_backend_plugins.native_html_readonly import (
        native_html_storage_backend as native,
    )
    from LiuXin_alpha.storage.store_backend_plugins.rclone_http_readonly import (
        rclone_http_storage_backend as rclone,
    )
    from LiuXin_alpha.storage.store_backend_plugins.wget_html_readonly import (
        wget_html_storage_backend as wget,
    )
    from LiuXin_alpha.ingest.sources.wget_utils import WgetResult
    from tests.storage.reconcile.test_native_html_store_db_sync import _html_result

    listing = [
        {"Path": name, "Name": name.split("/")[-1], "Size": len(name)}
        for name in NAMES
    ]
    monkeypatch.setattr(
        rclone, "run_rclone_json", lambda args, **_: [dict(entry) for entry in listing]
    )
    page = "".join(f'<a href="{name}">x</a>' for name in NAMES)
    monkeypatch.setattr(
        native.NativeHtmlReadOnlyStorageBackend,
        "_fetch_url",
        lambda self, url: _html_result(url, page if url == REMOTE else ""),
    )

    def run_wget(args, *, line_callback=None, **_):
        lines = [REMOTE + name for name in NAMES]
        for line in lines if line_callback is not None else ():
            line_callback(line)
        return WgetResult(
            args=list(args), returncode=0, stdout="\n".join(lines), stderr=""
        )

    monkeypatch.setattr(wget, "run_wget", run_wget)


class Catalogue:
    """One owning Core, and a durable worker a test drives by hand."""

    def __init__(self, runtime, path):
        self.runtime, self.path = runtime, path
        self.repository = runtime._durable_jobs.repository
        registry = JobHandlerRegistry()
        registry.register(
            WorkflowHandler(str(runtime.database.uuid), owner=lambda: runtime)
        )
        self.worker = JobWorker(repository=self.repository, handlers=registry)

    def submit(self, mode, root, *, identity="sync", **changes):
        return self.runtime.execute_command(
            CoreCommand(
                "sync.store.start",
                {
                    "sync_kwargs": {
                        "mode": mode,
                        "store_root_uri": str(root),
                        "store_kind": KINDS[mode],
                        **OPTIONS,
                        **changes,
                    }
                },
                command_id=identity,
            )
        )

    def work(self):
        publish(self.runtime._durable_jobs)
        assert self.worker.run_once()
        return self.last()

    def last(self):
        return max(self.repository.list_runs(), key=lambda run: run.job_run_id)

    def sync(self, mode, root, *, state="succeeded", **changes):
        self.submit(mode, root, **changes)
        run = self.work()
        assert run.state == state, run.error_text
        return json.loads(run.result_json)

    def claim(self):
        """Hold the submitted job as another worker would."""
        publish(self.runtime._durable_jobs)
        leased = self.repository.lease_next_run(worker_id="hand", lease_for_s=60)
        run = self.repository.mark_running(
            leased.job_run_id, worker_id="hand", lease_token=leased.lease_token
        )
        claim = WorkerClaim(
            str(self.runtime.database.uuid),
            self.repository.ledger_uuid,
            run.job_run_id,
            "hand",
            run.lease_token,
        )
        return claim, json.loads(run.payload_json)["kwargs"]

    def receipts(self):
        with closing(sqlite3.connect(self.path)) as connection:
            return [
                json.loads(outcome)["result"]["registered"]
                for (outcome,) in connection.execute(
                    "SELECT outcome_json FROM application_command_outcomes "
                    "WHERE operation=? ORDER BY rowid",
                    (RECORD_ROUTE,),
                )
            ]

    def stored(self):
        return stored(self.runtime.database)


def stored(database):
    """Read what a sync records, except when and under which random identity."""
    return {
        table: sorted(
            (
                sorted(
                    (column, str(value))
                    for column, value in row.items()
                    if not any(part in column for part in UNSTABLE)
                )
                for row in database.macros.get_rows(table)
            ),
        )
        for table in (
            "stores",
            "files",
            "file_store_links",
            "digital_assets",
            "asset_replicas",
        )
    }


@pytest.fixture(scope="module")
def empty(tmp_path_factory):
    root = tmp_path_factory.mktemp("empty")
    with opened(root, create=True):
        pass
    return root / "library.sqlite"


def opened(path, **options):
    return create_core(
        **options,
        database_path=path / "library.sqlite",
        start_jobs=False,
        durable_job_path=path / "jobs.sqlite",
        enable_maintenance=False,
        cache_type="schema_backed",
        backup=False,
    )


@pytest.fixture
def catalogue(empty, tmp_path):
    (tmp_path / "owned").mkdir()
    copyfile(empty, tmp_path / "owned/library.sqlite")
    with opened(tmp_path / "owned") as runtime:
        yield Catalogue(runtime, tmp_path / "owned/library.sqlite")


@pytest.fixture
def sealed(monkeypatch):
    """Fail the test if a job opens a catalogue instead of asking its owner."""
    monkeypatch.setattr(
        "LiuXin_alpha.core.workflow_jobs._open_library_services",
        lambda **_: pytest.fail("The worker opened a catalogue"),
    )


def facts(names=NAMES[:3]):
    return [
        asdict(
            FoundFile(
                name, name, len(name), None, hashlib.sha256(name.encode()).hexdigest()
            )
        )
        for name in names
    ]


# --- the same result as before ---------------------------------------------------


@pytest.mark.parametrize("mode", MODES)
def test_owned_and_direct_syncs_record_the_same(
    catalogue, empty, folder, remote, tmp_path, monkeypatch, mode
):
    root = folder if mode == "local" else REMOTE
    with monkeypatch.context() as patched:
        patched.setattr(
            "LiuXin_alpha.core.workflow_jobs._open_library_services",
            lambda **_: pytest.fail("The worker opened a catalogue"),
        )
        first = catalogue.sync(mode, root)
        owned = catalogue.stored()
        again = catalogue.sync(mode, root, identity="again")
    assert catalogue.stored() == owned

    (tmp_path / "direct").mkdir()
    copyfile(empty, tmp_path / "direct/library.sqlite")
    with opened(tmp_path / "direct") as runtime:
        monkeypatch.setattr(
            "LiuXin_alpha.core.workflow_jobs._open_library_services",
            lambda **_: nullcontext(runtime._library_services),
        )
        options = {
            "database_path": "unused",
            "mode": mode,
            "db_type": "SQLite",
            "store_root_uri": str(root),
            "store_kind": KINDS[mode],
            **OPTIONS,
        }
        reports = [run_sync_store_job(**options) for _ in range(2)]
        assert stored(runtime.database) == owned
    if mode == "local":
        assert len(owned["asset_replicas"]) == len(NAMES)
    else:
        assert len(owned["files"]) == len(NAMES)

    def counts(report):
        return {
            name: value
            for name, value in report.items()
            if not any(part in name for part in ("uuid", "duration", "timestamp"))
        }

    assert [counts(first), counts(again)] == [counts(report) for report in reports]


def test_repeating_a_sync_of_an_unchanged_store_writes_nothing(
    catalogue, folder, sealed
):
    catalogue.sync("local", folder)
    kept = catalogue.receipts()
    assert [done["inserted"] for done in kept] == [10, 10, 3]
    report = catalogue.sync("local", folder, identity="tomorrow")
    assert report["reused_replicas"] == len(NAMES)
    assert catalogue.receipts() == kept

    (folder / "shelf0/new.epub").write_bytes(b"new")
    assert catalogue.sync("local", folder, identity="later")["inserted_replicas"] == 1
    assert len(catalogue.receipts()) == len(kept) + 1


def test_new_files_are_readable_before_the_job_ends(
    catalogue, remote, sealed, monkeypatch
):
    """The owner publishes each batch, so nobody waits for a crawl to finish."""
    seen = []
    deliver = WorkerGateway.deliver

    def looking(gateway, command, checkpoint=None):
        answer = deliver(gateway, command, checkpoint)
        if command.name == RECORD_ROUTE:
            assert answer.result["persistence"] == "committed"
            assert answer.result["cache"] in ("published", "current", "refreshed")
            seen.append(len(catalogue.runtime.database.macros.get_rows("files")))
        return answer

    monkeypatch.setattr(WorkerGateway, "deliver", looking)
    catalogue.sync("rclone", REMOTE)
    assert seen == [10, 20, 23]


# --- failures ------------------------------------------------------------------------


def test_one_bad_file_is_reported_and_does_not_take_its_batch_with_it(
    catalogue, folder, sealed
):
    catalogue.sync("local", folder)
    (folder / NAMES[4]).write_bytes(b"different bytes at a claimed address")
    (folder / "shelf1/new.epub").write_bytes(b"new")
    kept = len(catalogue.receipts())
    for identity in ("second", "third"):
        # As before, a sync which could not record everything is not a success.
        report = catalogue.sync("local", folder, identity=identity, state="failed")
        assert [NAMES[4] in error for error in report["errors"]] == [True]
        assert report["inserted_replicas"] == (identity == "second")
        assert report["reused_replicas"] == len(NAMES) - 1 + (identity == "third")
    # No receipt remembers the failure, so repairing the file is enough.
    assert len(catalogue.receipts()) == kept + 1
    (folder / NAMES[4]).write_bytes(NAMES[4].encode())
    assert catalogue.sync("local", folder, identity="fourth")["errors"] == []


def test_overlong_name_is_reported_rather_than_refusing_its_batch(
    catalogue, remote, sealed, monkeypatch
):
    from LiuXin_alpha.storage.store_backend_plugins.rclone_http_readonly import (
        rclone_http_storage_backend as rclone,
    )

    long = "x" * MAX_FACT_BYTES + ".epub"
    monkeypatch.setattr(
        rclone,
        "run_rclone_json",
        lambda args, **_: [
            {"Path": name, "Name": name, "Size": 1} for name in ("a.epub", long)
        ],
    )
    report = catalogue.sync("rclone", REMOTE, state="failed")
    assert len(report["errors"]) == 1 and "too long" in report["errors"][0]
    assert len(catalogue.stored()["files"]) == 1


@pytest.mark.parametrize("mode", MODES)
def test_owner_which_cannot_commit_ends_the_job_and_a_retry_finishes_it(
    catalogue, folder, remote, sealed, monkeypatch, mode
):
    """A crawler ignores errors in its callbacks; this one must still stop it."""
    calls = []
    record_files = syncing.record_files

    def failing(*args):
        calls.append(len(args[-1]))
        if len(calls) == 2:
            raise OSError("disk full")
        return record_files(*args)

    root = folder if mode == "local" else REMOTE
    monkeypatch.setattr(syncing, "record_files", failing)
    catalogue.submit(mode, root)
    run = catalogue.work()
    assert run.state == "failed" and "disk full" in run.error_text
    assert calls == [10, 10]
    table = "asset_replicas" if mode == "local" else "files"
    assert len(catalogue.stored()[table]) == 10
    assert len(catalogue.receipts()) == 1
    catalogue.repository.retry_run(
        run.job_run_id, request_key="retry", acknowledge_possible_effects=True
    )
    assert catalogue.worker.run_once()
    assert catalogue.last().state == "succeeded", catalogue.last().error_text
    assert len(catalogue.stored()[table]) == len(NAMES)
    # The first batch was recognised, not recorded again.
    assert [done["inserted"] for done in catalogue.receipts()] == [10, 10, 3]
    assert calls == [10, 10, 10, 3]


@pytest.mark.parametrize("mode", ("local", "native"))
def test_cancelling_keeps_whole_batches_and_ends_as_cancelled(
    catalogue, folder, remote, sealed, monkeypatch, mode
):
    deliver = WorkerGateway.deliver

    def cancelling(gateway, command, checkpoint=None):
        answer = deliver(gateway, command, checkpoint)
        if command.name == RECORD_ROUTE:
            catalogue.repository.request_cancel(catalogue.last().job_run_id)
        return answer

    monkeypatch.setattr(WorkerGateway, "deliver", cancelling)
    catalogue.submit(mode, folder if mode == "local" else REMOTE)
    assert catalogue.work().state == "cancelled"
    assert len(catalogue.receipts()) == 1
    table = "asset_replicas" if mode == "local" else "files"
    assert len(catalogue.stored()[table]) == 10


# --- what the owner accepts ----------------------------------------------------------


def request(claim, batch):
    return CoreCommand(
        RECORD_ROUTE,
        {"claim": asdict(claim), "batch": asdict(batch)},
        command_id=batch.batch_id,
    )


@pytest.fixture
def held(catalogue, folder):
    """A claimed local sync whose Store is declared, and one honest batch for it."""
    catalogue.submit("local", folder)
    claim, options = catalogue.claim()
    store = catalogue.runtime.execute_command(
        CoreCommand(BEGIN_ROUTE, {"claim": asdict(claim), "crawl_rate": None})
    ).result["store"]
    batch = FoundFilesBatch(options["sync_id"], 0, store, facts())
    return SimpleNamespace(claim=claim, batch=batch, options=options, store=store)


@pytest.mark.parametrize("over_http", (False, True))
def test_only_the_live_claim_may_record(catalogue, held, over_http):
    with public_client(catalogue.runtime, over_http) as (client, error_type):
        first = client.execute_command(request(held.claim, held.batch)).result
        assert first["registered"]["inserted"] == 3
        replayed = client.execute_command(request(held.claim, held.batch)).result
        assert replayed["registered"] == first["registered"]
        fresh = replace(held.batch, position=1, files=facts(NAMES[3:6]))
        for claim in (
            replace(held.claim, lease_token="stale"),
            replace(held.claim, worker_id="other"),
            replace(held.claim, library_uuid="other"),
            replace(held.claim, ledger_uuid="other"),
            replace(held.claim, run_id=held.claim.run_id + 1),
        ):
            for batch in (held.batch, fresh):
                with pytest.raises(error_type):
                    client.execute_command(request(claim, batch))
            with pytest.raises(error_type):
                client.execute_command(
                    CoreCommand(
                        BEGIN_ROUTE, {"claim": asdict(claim), "crawl_rate": None}
                    )
                )
        catalogue.repository.request_cancel(held.claim.run_id)
        with pytest.raises(error_type):
            client.execute_command(request(held.claim, fresh))
    assert len(catalogue.stored()["asset_replicas"]) == 3


def changed(fact, **changes):
    return {"files": [{**fact, **changes}]}


FACT = facts()[0]


@pytest.mark.parametrize(
    "changes",
    (
        {"sync_id": "another"},
        {"sync_id": ""},
        {"position": -1},
        {"position": True},
        {"files": []},
        {"files": facts(NAMES[:1]) * (MAX_FILES + 1)},
        {"files": "abc"},
        {"files": ["abc"]},
        {"store": {"store_uuid": "x"}},
        {"store": {"store_uuid": "x", "store_name": "y"}},
        changed(FACT, key=""),
        changed(FACT, key="/etc/passwd"),
        changed(FACT, key="../outside.epub"),
        changed(FACT, key="a/../../outside.epub"),
        changed(FACT, key="a\x00b"),
        changed(FACT, key=7),
        changed(FACT, size=-1),
        changed(FACT, size=1.5),
        changed(FACT, size=True),
        changed(FACT, sha256=None),
        changed(FACT, sha256="ABC"),
        changed(FACT, sha256="g" * 64),
        changed(FACT, modified_ms="now"),
        changed(FACT, sql="DROP TABLE files"),
    ),
)
def test_facts_no_scanner_would_send_are_refused(catalogue, held, changes):
    before = catalogue.stored()
    with pytest.raises(CoreHandlerError):
        catalogue.runtime.execute_command(
            request(held.claim, replace(held.batch, **changes))
        )
    assert catalogue.stored() == before


def test_batch_cannot_name_a_store_the_job_did_not_capture(
    catalogue, held, tmp_path
):
    other = tmp_path / "other"
    other.mkdir()
    _, created = None, catalogue.runtime._library_services.storage.add_store(
        "Other", "filesystem", other, read_only=True
    )
    store = {**held.store, "store_uuid": str(created.store_uuid)}
    with pytest.raises(CoreHandlerError, match="another Store"):
        catalogue.runtime.execute_command(
            request(held.claim, replace(held.batch, store=store))
        )
    assert catalogue.stored()["asset_replicas"] == []


def test_batch_needs_its_own_command_id(catalogue, held):
    with pytest.raises(CoreHandlerError, match="stable command ID"):
        catalogue.runtime.execute_command(
            replace(request(held.claim, held.batch), command_id="chosen")
        )


def test_routes_are_for_administrators_and_survive_draining(catalogue):
    operations = catalogue.runtime.query("capabilities.list")["operations"]
    for name in (BEGIN_ROUTE, RECORD_ROUTE):
        assert name in catalogue.runtime._lifecycle.worker_operations
        assert [
            route["remote_capabilities"] for route in operations[name]["routes"]
        ] == [["admin"]]
