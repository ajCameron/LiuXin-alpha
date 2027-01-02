"""Run web ingests which borrow what they need from the catalogue's owner.

A real website on this machine, real files and a real catalogue. Every job here runs where
opening a catalogue fails the test.
"""

from __future__ import annotations

import json
import subprocess
import sys
import threading
import time
from collections import Counter
from shutil import copyfile
from types import SimpleNamespace
from uuid import uuid4

import pytest

from LiuXin_alpha.core.claimed_work import ClaimedWork
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError, CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.ingest.web.repository import remote_identity
from LiuXin_alpha.ingest.web.steps import STEPS
from tests.core.test_claimed_work import Held, replicas, retry, run
from tests.core.test_store_sync_workflow import catalogue as catalogue
from tests.core.test_store_sync_workflow import empty as empty
from tests.core.test_store_sync_workflow import sealed as sealed
from tests.ingest.test_web_acquisition import site as site

pytestmark = pytest.mark.usefixtures("sealed")


@pytest.fixture
def web(catalogue, site, tmp_path):
    """Give the library a Store for downloads, and a run's usual controls."""
    site["books"] = {"a.epub": b"first", "b.pdf": b"second", "c.epub": b"first"}
    links = "".join(f'<a href="{name}">book</a>' for name in site["books"])
    page = (200, {"Content-Type": "text/html"}, links.encode())
    site["overrides"]["/books/"] = page
    manager = catalogue.runtime.library.storage
    store = manager.add_filesystem_store("Kept", tmp_path / "kept")

    def controls(**more):
        return {
            "options": {
                "root_url": site["root"],
                "requests_per_hour": 0,
                "mode": "download",
                "destination": str(store.store_uuid),
                "min_free_bytes": 0,
                **more,
            }
        }

    return SimpleNamespace(
        site=site,
        controls=controls,
        manager=manager,
        rows=catalogue.runtime.database.macros.get_rows,
        files=lambda: sorted(
            path.read_bytes()
            for path in (tmp_path / "kept").rglob("*")
            if path.is_file()
        ),
        staged=lambda: [
            path
            for path in catalogue.path.parent.rglob("web-ingest/*/*")
            if path.name != "owner.json"
        ],
    )


def books_read(web):
    return [
        path
        for method, path in web.site["requests"]
        if method == "GET" and path.endswith((".epub", ".pdf"))
    ]


def test_a_website_is_registered_then_downloaded_without_opening_the_catalogue(
    catalogue, web
):
    registered = run(
        catalogue,
        "ingest.web.start",
        web.controls(mode="register", destination=None),
    ).result
    assert registered["status"] == "complete" and registered["registered_files"] == 3
    assert not books_read(web) and web.rows("digital_assets") == ()
    kept = run(catalogue, "ingest.web.start", web.controls(registered_only=True)).result
    assert kept["status"] == "complete" and kept["downloaded_files"] == 3
    # Two addresses lead to the same bytes, which are kept once.
    assert (kept["assets_created"], kept["replicas_created"]) == (2, 2)
    assert web.files() == [b"first", b"second"] and not web.staged()
    assert {
        row["asset_replica_presence_status"]
        for row in replicas(catalogue, "Kept").values()
    } == {"verified"}
    status = catalogue.runtime.query("ingest.web.status", {"run_id": kept["run_id"]})
    assert {item["state"] for item in status["items"]} == {"downloaded"}
    assert all(item["receipt"]["verified"] for item in status["items"])
    assert status["received_bytes"] == kept["downloaded_bytes"] == 16


def test_links_are_sent_together(catalogue, web, monkeypatch):
    """Each step holds up everybody else for a moment."""
    names = [f"{number:03}.epub" for number in range(50)]
    links = "".join(f'<a href="{name}">book</a>' for name in names)
    page = (200, {"Content-Type": "text/html"}, links.encode())
    web.site["overrides"]["/books/"] = page
    asked, step = Counter(), ClaimedWork.step

    def counted(work, name, **arguments):
        asked[name] += 1
        return step(work, name, **arguments)

    monkeypatch.setattr(ClaimedWork, "step", counted)
    controls = web.controls(mode="register", destination=None)
    report = run(catalogue, "ingest.web.start", controls).result
    assert report["registered_files"] == 50
    # More only if this machine is so slow that links had to wait for two seconds.
    assert 3 <= asked["web.select"] < 25


@pytest.mark.parametrize("done", [False, True], ids=["before", "after"])
@pytest.mark.parametrize(
    "lost_at",
    [
        "web.begin",
        "web.select",
        "web.discovered",
        "web.staged",
        "web.copy.plan",
        "web.copy.record",
        "web.finish",
    ],
)
def test_a_lost_worker_s_run_is_continued_and_nothing_is_fetched_or_kept_twice(
    catalogue, web, monkeypatch, lost_at, done
):
    """The worker disappears just before or after a step. No later step arrives either."""
    step, lost = ClaimedWork.step, []

    def losing(work, name, **arguments):
        if lost or name == lost_at:
            if done and not lost:
                step(work, name, **arguments)
            lost.append(name)
            raise RuntimeError("worker lost")
        return step(work, name, **arguments)

    with monkeypatch.context() as patch:
        patch.setattr(ClaimedWork, "step", losing)
        first = run(catalogue, "ingest.web.start", web.controls(), state="failed")
    assert lost[0] == lost_at
    read = len(books_read(web))
    second = retry(catalogue, first).result
    assert second["status"] == "complete", second["errors"]
    assert second["downloaded_files"] + second["already_completed"] == 3
    assert len(web.rows("web_ingest_runs")) == 1
    assert len(web.rows("web_ingest_items")) == len(web.rows("remote_files")) == 3
    assert len(web.rows("digital_assets")) == len(web.rows("asset_replicas")) == 2
    assert web.files() == [b"first", b"second"] and not web.staged()
    # Only a download whose end was never heard of is made again.
    again = 1 if (lost_at, done) == ("web.staged", False) else 0
    assert read + len(books_read(web)[read:]) == 3 + again


def test_an_interrupted_job_continues_by_itself_if_it_says_which_run_it_began(
    catalogue, web
):
    handler = catalogue.worker.handlers.get("core.workflow.v1")
    catalogue.runtime.execute_command(CoreCommand("ingest.web.start", web.controls()))
    catalogue.claim()
    payload = json.loads(catalogue.last().payload_json)
    assert handler.can_resume(json.dumps(payload))
    del payload["kwargs"]["request_id"]  # As jobs were saved before.
    assert not handler.can_resume(json.dumps(payload))


def test_nobody_else_takes_over_a_run_which_is_still_claimed(
    catalogue, web, monkeypatch
):
    step = ClaimedWork.step

    def losing(work, name, **arguments):
        if name != "web.begin":
            raise RuntimeError("worker lost")
        return step(work, name, **arguments)

    with monkeypatch.context() as patch:
        patch.setattr(ClaimedWork, "step", losing)
        run(catalogue, "ingest.web.start", web.controls(), state="failed")
    saved = web.rows("web_ingest_runs")[0]["web_ingest_run_id"]
    other = run(catalogue, "ingest.web.start", {"resume": saved}, state="failed")
    assert "is active" in other.run.error_text


def test_a_damaged_copy_is_reported_and_never_overwritten(catalogue, web, tmp_path):
    controls = web.controls(include=["*/a.epub"])
    run(catalogue, "ingest.web.start", controls)
    (key,) = replicas(catalogue, "Kept")
    damaged = tmp_path / "kept" / key
    damaged.chmod(0o644)
    damaged.write_bytes(b"wrong")
    report = run(catalogue, "ingest.web.start", controls, state="failed").result
    assert report["status"] == "partial" and "did not verify" in report["errors"][0]
    (row,) = replicas(catalogue, "Kept").values()
    assert row["asset_replica_presence_status"] == "corrupt"
    assert damaged.read_bytes() == b"wrong"
    assert len(web.staged()) == 1  # The download is kept for another try.


def test_a_lost_copy_comes_back_at_its_own_address(catalogue, web, tmp_path):
    controls = web.controls(include=["*/a.epub"])
    run(catalogue, "ingest.web.start", controls)
    (key,) = replicas(catalogue, "Kept")
    kept = tmp_path / "kept" / key
    kept.chmod(0o644)
    kept.unlink()
    report = run(catalogue, "ingest.web.start", controls).result
    assert report["status"] == "complete", report["errors"]
    assert (report["assets_created"], report["replicas_created"]) == (0, 0)
    assert list(replicas(catalogue, "Kept")) == [key]
    assert kept.read_bytes() == b"first"


def test_core_answers_while_a_website_is_slow(catalogue, web):
    """Nothing is held while the job waits for the network."""
    asked, answer = threading.Event(), threading.Event()

    class Slow(dict):
        def get(self, path, default=None):
            if path == "/books/a.epub":
                asked.set()
                assert answer.wait(30)
            return super().get(path, default)

    web.site["overrides"] = Slow(web.site["overrides"])
    catalogue.runtime.execute_command(
        CoreCommand("ingest.web.start", web.controls(), command_id=uuid4().hex)
    )
    job = threading.Thread(target=catalogue.work)
    job.start()
    try:
        assert asked.wait(30)
        assert catalogue.runtime._command_lock.acquire(timeout=5)
        catalogue.runtime._command_lock.release()
    finally:
        answer.set()
        job.join(60)
    assert catalogue.last().state == "succeeded", catalogue.last().error_text


def test_cancelling_stops_a_download_and_keeps_nothing_of_it(catalogue, web):
    class Cancelling(dict):
        def get(self, path, default=None):
            if path == "/books/b.pdf":
                catalogue.repository.request_cancel(catalogue.last().job_run_id)
            return super().get(path, default)

    web.site["overrides"] = Cancelling(web.site["overrides"])
    run(catalogue, "ingest.web.start", web.controls(), state="cancelled")
    assert web.files() == [b"first"] and not web.staged()
    assert len(web.rows("digital_assets")) == 1


def test_the_owner_refuses_what_a_run_did_not_ask_for(catalogue, web):
    held = Held(catalogue, "ingest.web.start", web.controls(max_file_bytes=10))
    begun = held.work.step("web.begin")
    mine = {"run_id": begun["run_id"], "claim": begun["claim"]}
    root = web.site["root"]
    remote_id = remote_identity(root, root + "a.epub")
    receipt = {
        "remote_file_id": remote_id,
        "source_url": root + "a.epub",
        "size_bytes": 5,
        "sha256": "a" * 64,
    }

    def refused(name, **arguments):
        with pytest.raises((CoreDispatchError, CoreHandlerError, ValueError)):
            held.work.step(name, **{**mine, **arguments})

    for url in (
        "https://elsewhere.test/a.epub",
        root.removesuffix("books/") + "a.epub",
        root + "a.exe",
        root + "x/../a.epub",
    ):
        refused("web.select", links=[{"url": url, "referrer": None}])
    refused("web.select", links=[])
    refused("web.select", links=[{"url": root + "a.epub", "referrer": None}] * 51)
    refused("web.staged", remote_id=remote_id, receipt=receipt)  # Not selected yet.
    held.work.step(
        "web.select", **mine, links=[{"url": root + "a.epub", "referrer": None}]
    )
    refused("web.copy.plan", remote_id=remote_id)  # Not downloaded yet.
    refused("web.staged", remote_id=remote_id, receipt={**receipt, "size_bytes": 11})
    refused("web.staged", remote_id=remote_id, receipt={**receipt, "sha256": "no"})
    other = {**receipt, "source_url": root + "b.pdf"}
    refused("web.staged", remote_id=remote_id, receipt=other)
    held.work.step("web.staged", **mine, remote_id=remote_id, receipt=receipt)
    key = held.work.step("web.copy.plan", **mine, remote_id=remote_id)["copy_key"]
    found = {
        "copy_key": key,
        "size": 5,
        "sha256": "b" * 64,
        "state": "verified",
        "problem": None,
    }
    refused("web.copy.record", remote_id=remote_id, found=found)
    for name in STEPS:
        if name not in {"web.begin", "web.known"}:
            refused(name, claim="somebody else's")
    refused("catalog.entity.create")
    assert web.rows("digital_assets") == ()


def test_a_killed_core_s_web_ingest_finishes_in_the_next_one(empty, site, tmp_path):
    """The process is gone, and with it its claim on the run, which hadn't expired."""
    path = tmp_path / "library.sqlite"
    copyfile(empty, path)
    asked, answer = threading.Event(), threading.Event()

    class Slow(dict):
        def get(self, name, default=None):
            if name == "/books/b.pdf" and not answer.is_set():
                asked.set()
                answer.wait(60)
            return super().get(name, default)

    site["books"] = {"a.epub": b"first", "b.pdf": b"second"}
    site["overrides"] = Slow()
    script = (
        "import json, sys, time\n"
        "from pathlib import Path\n"
        "from LiuXin_alpha.core.factory import create_core\n"
        "from LiuXin_alpha.core.commands import CoreCommand\n"
        "core = create_core(database_path=sys.argv[1], enable_maintenance=False)\n"
        "store = core.library.storage.add_filesystem_store('Kept', Path(sys.argv[2]))\n"
        "options = {**json.loads(sys.argv[3]), 'destination': str(store.store_uuid)}\n"
        "core.execute_command(CoreCommand('ingest.web.start', {'options': options}))\n"
        "time.sleep(120)\n"
    )
    options = {
        "root_url": site["root"],
        "requests_per_hour": 0,
        "mode": "download",
        "min_free_bytes": 0,
    }
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            script,
            str(path),
            str(tmp_path / "kept"),
            json.dumps(options),
        ]
    )
    try:
        assert asked.wait(60)
    finally:
        child.kill()
        child.wait(30)
        answer.set()
    with create_core(database_path=path, enable_maintenance=False) as core:
        rows = core.database.macros.get_rows
        limit = time.monotonic() + 90
        while rows("web_ingest_runs")[0]["web_ingest_run_status"] != "complete":
            assert time.monotonic() < limit, rows("web_ingest_runs")
            time.sleep(0.2)
        assert len(rows("web_ingest_runs")) == 1
        assert len(rows("digital_assets")) == len(rows("asset_replicas")) == 2
    read = [name for method, name in site["requests"] if method == "GET"]
    assert read.count("/books/a.epub") == 1 and read.count("/books/") == 1
