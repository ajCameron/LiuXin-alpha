"""Run jobs which borrow what they need from the catalogue's owner.

Real files, archives and catalogues; only a crawl's network is replaced. Every job here
runs where opening a catalogue fails the test. Process death is in the crash tests.
"""

import hashlib
import json
import shutil
from dataclasses import asdict, replace
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest
from LiuXin_alpha_plugins.api.jobs.errors import JobLeaseLost

from LiuXin_alpha.core.claimed_work import STEP_ROUTE, ClaimedWork
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError, CoreHandlerError
from LiuXin_alpha.core.worker_gateway import WorkerGateway
from LiuXin_alpha.storage.api import Location
from LiuXin_alpha.storage.backup import BackupWorkflowRepository, SquashfsBackupWorkflow
from tests.core.test_metadata_workflow_boundary import public_client
from tests.core.test_store_sync_workflow import NAMES, REMOTE
from tests.core.test_store_sync_workflow import catalogue as catalogue
from tests.core.test_store_sync_workflow import empty as empty
from tests.core.test_store_sync_workflow import folder as folder
from tests.core.test_store_sync_workflow import remote as remote
from tests.core.test_store_sync_workflow import sealed as sealed

pytestmark = pytest.mark.usefixtures("sealed")
archiver = pytest.mark.skipif(
    shutil.which("mksquashfs") is None, reason="squashfs-tools are not installed"
)


def run(catalogue, command, payload, *, state="succeeded", identity=None):
    """Submit one job, run it on a worker, and return its result."""
    catalogue.runtime.execute_command(
        CoreCommand(command, payload, command_id=identity or uuid4().hex)
    )
    finished = catalogue.work()
    assert finished.state == state, finished.error_text
    return SimpleNamespace(
        **{"run": finished, "result": json.loads(finished.result_json or "null")}
    )


def retry(catalogue, finished, *, state="succeeded"):
    catalogue.repository.retry_run(
        finished.run.job_run_id,
        request_key=uuid4().hex,
        acknowledge_possible_effects=True,
    )
    assert catalogue.worker.run_once()
    last = catalogue.last()
    assert last.state == state, (last.error_text, last.result_json)
    return SimpleNamespace(run=last, result=json.loads(last.result_json or "null"))


def replicas(catalogue, store_name):
    """Map each file a Store holds to what is known about it."""
    macros = catalogue.runtime.database.macros
    stores = {row["store_id"]: row["store_name"] for row in macros.get_rows("stores")}
    return {
        row["asset_replica_storage_key"]: row
        for row in macros.get_rows("asset_replicas")
        if stores[row["asset_replica_store_id"]] == store_name
    }


# --- folders ---------------------------------------------------------------------------


@pytest.fixture
def copying(folder, tmp_path):
    managed = tmp_path / "managed"
    return SimpleNamespace(
        source=folder,
        managed=managed,
        payload={
            "disk_path": str(folder),
            "store_name": "Originals",
            "ebook_extensions": ["epub"],
            "folder_options": {"copy_root": str(managed), "copy_name": "Managed"},
        },
        files=lambda: sorted(
            path.read_bytes() for path in managed.rglob("*") if path.is_file()
        ),
    )


def test_folder_is_registered_and_copied_without_opening_the_catalogue(
    catalogue, copying
):
    first = run(catalogue, "ingest.disk.start", copying.payload).result
    assert first["inserted_replicas"] == first["copied_assets"] == len(NAMES)
    assert copying.files() == sorted(name.encode() for name in NAMES)
    kept = replicas(catalogue, "Managed")
    assert len(kept) == len(NAMES)
    assert {row["asset_replica_presence_status"] for row in kept.values()} == {
        "verified"
    }
    assert {row["asset_replica_mode"] for row in kept.values()} == {"active"}
    again = run(
        catalogue,
        "ingest.disk.start",
        copying.payload
        | {"folder_options": {"copy_store_uuid": first["destination_store_uuid"]}},
    ).result
    assert (again["copied_assets"], again["reused_copies"]) == (0, len(NAMES))
    assert replicas(catalogue, "Managed").keys() == kept.keys()


def test_folder_preview_registers_nothing(catalogue, copying):
    report = run(
        catalogue,
        "ingest.disk.start",
        copying.payload | {"folder_options": {"preview_only": True}},
    ).result
    assert report["ebook_candidates"] == len(NAMES) and report["preview_only"]
    assert catalogue.runtime.database.macros.get_rows("stores") == ()


def test_damaged_copy_is_reported_and_never_overwritten(catalogue, copying):
    first = run(catalogue, "ingest.disk.start", copying.payload).result
    chosen = {"folder_options": {"copy_store_uuid": first["destination_store_uuid"]}}
    key = next(iter(replicas(catalogue, "Managed")))
    damaged = copying.managed / key
    damaged.chmod(0o644)
    damaged.write_bytes(b"rot")

    def state():
        return replicas(catalogue, "Managed")[key]["asset_replica_presence_status"]

    failed = run(
        catalogue, "ingest.disk.start", copying.payload | chosen, state="failed"
    ).result
    assert ["did not verify" in error for error in failed["errors"]] == [True]
    assert failed["reused_copies"] == len(NAMES) - 1
    assert state() == "corrupt" and damaged.read_bytes() == b"rot"
    damaged.unlink()  # A person has looked at it and decided.
    repaired = run(catalogue, "ingest.disk.start", copying.payload | chosen).result
    assert (repaired["copied_assets"], repaired["errors"]) == (1, [])
    assert state() == "verified"
    assert copying.files() == sorted(name.encode() for name in NAMES)


def test_one_failed_copy_is_that_file_s_error_and_a_retry_makes_it(
    catalogue, copying, monkeypatch
):
    from LiuXin_alpha.ingest.folder import FolderCopies

    copy, failing = FolderCopies._copy, [NAMES[5]]

    def sometimes(copies, found):
        if found.key in failing:
            raise OSError("disk full")
        copy(copies, found)

    monkeypatch.setattr(FolderCopies, "_copy", sometimes)
    first = run(catalogue, "ingest.disk.start", copying.payload, state="failed")
    assert [NAMES[5] in error for error in first.result["errors"]] == [True]
    assert first.result["inserted_replicas"] == len(NAMES)
    assert first.result["copied_assets"] == len(NAMES) - 1
    failing.clear()
    # The new Store is the one the first attempt made, though it is not empty now.
    second = retry(catalogue, first).result
    assert second["destination_store_uuid"] == first.result["destination_store_uuid"]
    assert (second["copied_assets"], second["reused_copies"]) == (1, len(NAMES) - 1)
    assert len(replicas(catalogue, "Managed")) == len(NAMES)


def test_copy_left_unrecorded_by_a_lost_worker_is_used(catalogue, copying, monkeypatch):
    """The bytes are there and nothing says so: the next attempt finds and checks them."""
    step = ClaimedWork.step
    lost = []

    def losing(work, name, **arguments):
        if name == "copies.record" and not lost:
            lost.append(arguments)
            raise RuntimeError("worker lost")
        return step(work, name, **arguments)

    monkeypatch.setattr(ClaimedWork, "step", losing)
    first = run(catalogue, "ingest.disk.start", copying.payload, state="failed")
    assert "worker lost" in first.run.error_text
    assert replicas(catalogue, "Managed") == {} and len(copying.files()) == 1
    second = retry(catalogue, first).result
    assert second["copied_assets"] == len(NAMES)
    assert copying.files() == sorted(name.encode() for name in NAMES)
    assert len(replicas(catalogue, "Managed")) == len(NAMES)


# --- crawls and providers --------------------------------------------------------------


@pytest.mark.parametrize("kind", ("wget_html", "native-html"))
def test_remote_html_ingest_records_through_the_owner(catalogue, remote, kind):
    options = {
        "remote_url": REMOTE,
        "store_name": "Crawled",
        "max_depth": 1,
        "respect_robots": False,
        "ebook_extensions": ["epub"],
        "source_label": "crawl",
    }
    payload = {"kind": kind, "options": options}
    report = run(catalogue, "ingest.remote-html.start", payload).result
    assert report["inserted_files"] == len(NAMES) and report["errors"] == []
    again = run(catalogue, "ingest.remote-html.start", payload).result
    assert again["unchanged_files"] == len(NAMES)
    rows = catalogue.runtime.database.macros.get_rows("files")
    assert {row["file_storage_key"] for row in rows} == set(NAMES)
    assert {row["file_source"] for row in rows} == {"crawl"}


def test_remote_html_ingest_refuses_unknown_options_before_crawling(catalogue):
    failed = run(
        catalogue,
        "ingest.remote-html.start",
        {"kind": "native_html", "options": {"remote_url": REMOTE, "sql": "x"}},
        state="failed",
    )
    assert "sql" in failed.run.error_text
    assert catalogue.runtime.database.macros.get_rows("stores") == ()


# --- backups ---------------------------------------------------------------------------


@pytest.fixture
def backup(catalogue, tmp_path):
    """Plan backups of three local files and one which lives in a managed Store."""
    sources = tmp_path / "sources"
    sources.mkdir()
    for name in "abc":
        (sources / f"{name}.epub").write_bytes(name.encode() * 1000)
    vault = tmp_path / "vault"
    vault.mkdir()
    storage = catalogue.runtime._library_services.storage
    store = storage.add_store("Vault", "filesystem", vault, read_only=False).store_uuid
    (vault / "d.epub").write_bytes(b"d" * 1000)

    def digest(data):
        return {"algorithm": "sha256", "value": hashlib.sha256(data).hexdigest()}

    def spec(name, **changes):
        return {
            "workflow_name": name,
            "workflow_kind": "squashfs_pack",
            "output_target": str(tmp_path / f"{name}.sqsh"),
            "staging_target": str(tmp_path / f"{name}-stage"),
            "sources": [
                *(
                    {
                        "source_kind": "local_path",
                        "source_identifier": str(sources / f"{letter}.epub"),
                        "archive_path": f"{letter}.epub",
                        "expected_size": 1000,
                        "expected_digest": digest(letter.encode() * 1000),
                    }
                    for letter in "abc"
                ),
                {
                    "source_kind": "store_location",
                    "source_identifier": {"store_ref": str(store), "key": "d.epub"},
                    "archive_path": "d.epub",
                    "source_store_ref": str(store),
                },
            ],
            **changes,
        }

    def save(name, **changes):
        return catalogue.runtime.command(
            "backup.workflow.save", {"workflow_spec": spec(name, **changes)}
        )["workflow_id"]

    return SimpleNamespace(
        spec=spec,
        save=save,
        store=store,
        vault=vault,
        sources=sources,
        repository=BackupWorkflowRepository(catalogue.runtime.database),
        root=tmp_path,
    )


def members(archive):
    from LiuXin_alpha.storage.store_backend_plugins.squashfs_readonly.squashfs_readonly_storage_backend import (
        SquashfsReadOnlyStorageBackend,
    )

    store = SquashfsReadOnlyStorageBackend(url=str(archive), name="check")
    return {
        location.key: store.read_bytes(location) for location in store.iter_locations()
    }


CONTENTS = {f"{letter}.epub": letter.encode() * 1000 for letter in "abcd"}


@archiver
def test_saved_backup_runs_and_registers_its_archive(catalogue, backup):
    workflow = backup.save("nightly")
    result = run(catalogue, "backup.workflow.start", {"workflow_id": workflow}).result
    assert result["registered_output"]["presence_links_created"] == 4
    assert members(backup.root / "nightly.sqsh") == CONTENTS
    saved = backup.repository.load_checkpoint(workflow)
    assert saved.status.value == "complete" and saved.next_source_index == 4
    storage = catalogue.runtime._library_services.storage
    assert "nightly" in {
        store.store_name for store in storage.iter_store_configurations()
    }
    # Starting a complete backup only reports it.
    again = run(catalogue, "backup.workflow.start", {"workflow_id": workflow}).result
    assert again["registered_output"] == result["registered_output"]
    names = [
        row["store_name"]
        for row in catalogue.runtime.database.macros.get_rows("stores")
    ]
    assert sorted(names) == ["Vault", "nightly"]


@archiver
def test_backup_may_be_written_into_a_store(catalogue, backup):
    target = {"store_ref": str(backup.store), "key": "archives/weekly.sqsh"}
    workflow = backup.save("weekly", output_target=target)
    run(catalogue, "backup.workflow.start", {"workflow_id": workflow})
    assert members(backup.vault / "archives/weekly.sqsh") == CONTENTS


@archiver
def test_unsaved_backup_changes_nothing_in_the_catalogue(catalogue, backup):
    before = catalogue.stored()
    result = run(
        catalogue, "backup.squashfs.start", {"workflow_spec": backup.spec("once")}
    ).result
    assert result["status"] == "complete"
    assert members(backup.root / "once.sqsh") == CONTENTS
    assert catalogue.stored() == before


@archiver
def test_failed_backup_keeps_its_progress_and_a_retry_continues(catalogue, backup):
    missing = backup.sources / "c.epub"
    data = missing.read_bytes()
    missing.unlink()
    workflow = backup.save("nightly")
    failed = run(
        catalogue, "backup.workflow.start", {"workflow_id": workflow}, state="failed"
    )
    saved = backup.repository.load_checkpoint(workflow)
    assert saved.status.value == "failed" and saved.next_source_index == 2
    assert "c.epub" in saved.last_error
    missing.write_bytes(data)
    (backup.sources / "a.epub").unlink()  # Already staged, so no longer needed.
    retry(catalogue, failed)
    assert members(backup.root / "nightly.sqsh") == CONTENTS


@archiver
def test_cancelled_backup_stops_between_files_and_continues_later(
    catalogue, backup, monkeypatch
):
    step, staged = ClaimedWork.step, []

    def cancelling(work, name, **arguments):
        answer = step(work, name, **arguments)
        if name == "backup.save":
            staged.append(arguments["checkpoint"]["next_source_index"])
            if len(staged) == 2:
                catalogue.repository.request_cancel(catalogue.last().job_run_id)
        return answer

    monkeypatch.setattr(ClaimedWork, "step", cancelling)
    workflow = backup.save("nightly")
    cancelled = run(
        catalogue, "backup.workflow.start", {"workflow_id": workflow}, state="cancelled"
    )
    assert backup.repository.load_checkpoint(workflow).next_source_index == 2
    retry(catalogue, cancelled)
    # The two staged files were checked, not copied again.
    assert staged == [1, 2, 3, 4, 4]
    assert members(backup.root / "nightly.sqsh") == CONTENTS


def test_backup_progress_joins_one_transaction(catalogue, backup):
    """Each of these used to wait for a lock its own thread held."""
    repository, api = backup.repository, catalogue.runtime.services.metadata
    workflow = backup.save("nightly")
    saved = repository.load_checkpoint(workflow)

    def failing(bound):
        repository.save_checkpoint(workflow, replace(saved, last_error="lost"))
        assert repository.load_checkpoint(workflow).last_error == "lost"
        repository.save_workflow_declaration(saved.declaration)
        raise RuntimeError("roll back")

    with pytest.raises(RuntimeError, match="roll back"):
        api.batch(failing)
    assert repository.load_checkpoint(workflow) == saved
    assert len(list(repository.iter_workflow_declarations())) == 1


# --- publishing ------------------------------------------------------------------------


@pytest.fixture
def publishing(catalogue, tmp_path):
    """Three legacy file rows in a local Store, one without a recorded digest."""
    root = tmp_path / "legacy"
    root.mkdir()
    storage, macros = (
        catalogue.runtime._library_services.storage,
        catalogue.runtime.database.macros,
    )
    storage.add_store("Legacy", "filesystem", root, read_only=False)
    (store,) = macros.get_rows("stores")
    macros.update_row("stores", store["store_id"], {"store_root_uri": str(root)})
    files = []
    for name in "abc":
        data = name.encode() * 1000
        (root / f"{name}.epub").write_bytes(data)
        row = {
            "file_store_id": store["store_id"],
            "file_storage_key": f"{name}.epub",
            "file_name": f"{name}.epub",
            "file_size_bytes": len(data),
        }
        if name != "c":
            row["file_hash_sha256"] = hashlib.sha256(data).hexdigest()
        files.append(macros.insert_row("files", row))
    archive = tmp_path / "pack.sqsh"
    return SimpleNamespace(
        root=root,
        archive=archive,
        files=files,
        payload={"file_ids": files, "archive": str(archive), "store_name": "Pack"},
        store=lambda: next(
            row for row in macros.get_rows("stores") if row["store_name"] == "Pack"
        ),
    )


PACKED = {key: data for key, data in CONTENTS.items() if key != "d.epub"}


@archiver
def test_files_are_published_as_a_locked_store(catalogue, publishing):
    report = run(
        catalogue, "backup.squashfs.publish-files.start", publishing.payload
    ).result
    assert report["errors"] == [] == report["hash_mismatches"]
    assert (report["verified_files"], report["duplicated_files"]) == (3, 3)
    assert (report["digital_assets_registered"], report["replicas_registered"]) == (
        3,
        6,
    )
    assert members(publishing.archive) == PACKED
    store = publishing.store()
    assert store["store_kind"] == "squashfs_readonly"
    packed = replicas(catalogue, "Pack")
    assert packed.keys() == PACKED.keys()
    assert {row["asset_replica_presence_status"] for row in packed.values()} == {
        "verified"
    }
    # The owner can read the new Store at once.
    storage = catalogue.runtime._library_services.storage
    lent = storage.get_store(UUID(store["store_uuid"]))
    assert lent.read_bytes(lent.location("a.epub")) == b"a" * 1000
    again = run(
        catalogue,
        "backup.squashfs.publish-store.start",
        {"store_id": store["store_id"]},
        state="failed",
    )
    assert "already a published" in again.run.error_text


@archiver
def test_source_changed_since_it_was_chosen_stops_the_archive(
    catalogue, publishing, monkeypatch
):
    step, source = ClaimedWork.step, publishing.root / "a.epub"

    def changing(work, name, **arguments):
        if name == "publish.plan" and not catalogue.last().attempt_number > 1:
            source.write_bytes(b"changed")
        return step(work, name, **arguments)

    monkeypatch.setattr(ClaimedWork, "step", changing)
    failed = run(
        catalogue,
        "backup.squashfs.publish-files.start",
        publishing.payload,
        state="failed",
    )
    assert "changed size" in failed.result["errors"][0]
    assert not publishing.archive.exists()
    assert json.loads(publishing.store()["store_scratch"])["squashfs_state"] == "failed"
    source.write_bytes(b"a" * 1000)
    retry(catalogue, failed)
    assert members(publishing.archive) == PACKED


@archiver
def test_publication_cut_off_before_its_replicas_is_finished_by_a_retry(
    catalogue, publishing, monkeypatch
):
    step, lost = ClaimedWork.step, []

    def losing(work, name, **arguments):
        if name == "publish.refresh" and not lost:
            lost.append(name)
            raise KeyboardInterrupt
        return step(work, name, **arguments)

    monkeypatch.setattr(ClaimedWork, "step", losing)
    catalogue.runtime.execute_command(
        CoreCommand("backup.squashfs.publish-files.start", publishing.payload)
    )
    with pytest.raises(KeyboardInterrupt):
        catalogue.work()
    assert publishing.store()["store_kind"] == "squashfs_readonly"
    assert replicas(catalogue, "Pack") == {}
    last = catalogue.last()
    if last.state == "running":
        catalogue.repository.mark_failed(
            last.job_run_id,
            worker_id=last.worker_id,
            lease_token=last.lease_token,
            error_text="lost",
        )
    report = retry(catalogue, SimpleNamespace(run=last)).result
    assert report["replicas_registered"] == 6
    assert replicas(catalogue, "Pack").keys() == PACKED.keys()


@archiver
def test_outcomes_must_match_the_files_chosen_when_they_are_recorded(
    catalogue, publishing
):
    held = Held(catalogue, "backup.squashfs.publish-files.start", publishing.payload)
    held.work.step("publish.declare", measured=[[publishing.files[2], "0" * 64]])
    files = held.work.step("publish.plan")["files"]
    assert files[2]["sha256"] == "0" * 64
    verified = [
        member | {"state": "verified", "archive_sha256": "0" * 64, "archive_size": 1}
        for member in files
    ]
    before = catalogue.stored()
    for changed in (
        verified[:2],
        verified + verified[:1],
        [verified[0] | {"archive_path": "other.epub"}, *verified[1:]],
        [verified[0] | {"file_id": 99}, *verified[1:]],
    ):
        with pytest.raises(CoreHandlerError, match="changed while"):
            held.work.step("publish.record", files=changed, build={"file_count": 3})
    assert catalogue.stored() == before


# --- what the owner accepts --------------------------------------------------------------


class Held:
    """A job claimed by hand, so a test can send whatever it likes."""

    def __init__(self, catalogue, command, payload):
        self.catalogue = catalogue
        catalogue.runtime.execute_command(CoreCommand(command, payload))
        self.claim, self.options = catalogue.claim()
        self.work = ClaimedWork(
            WorkerGateway(catalogue.runtime), self.claim, lambda: None
        )

    def send(self, client, claim, name, arguments):
        payload = {"claim": asdict(claim), "step": name, "arguments": arguments}
        return client.execute_command(CoreCommand(STEP_ROUTE, payload))


@pytest.mark.parametrize("over_http", (False, True))
def test_steps_need_the_live_claim_of_a_job_which_declares_them(
    catalogue, backup, over_http
):
    held = Held(
        catalogue, "backup.workflow.start", {"workflow_id": backup.save("nightly")}
    )
    with public_client(catalogue.runtime, over_http) as (client, error_type):
        assert held.send(client, held.claim, "backup.load", {}).ok
        for claim, name in (
            (replace(held.claim, lease_token="stale"), "backup.load"),
            (replace(held.claim, worker_id="other"), "backup.load"),
            (replace(held.claim, library_uuid="other"), "backup.load"),
            (replace(held.claim, run_id=held.claim.run_id + 1), "backup.load"),
            (held.claim, "copies.plan"),
            (held.claim, "catalog.entity.create"),
            (held.claim, ""),
        ):
            with pytest.raises(error_type):
                held.send(client, claim, name, {})
        catalogue.repository.request_cancel(held.claim.run_id)
        with pytest.raises(error_type):
            held.send(client, held.claim, "backup.load", {})


def test_step_is_undone_when_the_claim_is_lost_before_it_commits(
    catalogue, backup, monkeypatch
):
    workflow = backup.save("nightly")
    held = Held(catalogue, "backup.workflow.start", {"workflow_id": workflow})
    save = BackupWorkflowRepository.save_checkpoint

    def losing(repository, *arguments):
        save(repository, *arguments)
        catalogue.repository.request_cancel(held.claim.run_id)

    monkeypatch.setattr(BackupWorkflowRepository, "save_checkpoint", losing)
    before = backup.repository.load_checkpoint(workflow)
    progress = held.work.step("backup.load")["checkpoint"] | {"last_error": "late"}
    with pytest.raises(CoreHandlerError):
        held.work.step("backup.save", checkpoint=progress)
    assert backup.repository.load_checkpoint(workflow) == before


def test_store_is_lent_only_inside_core_to_a_live_job_which_uses_one(
    catalogue, backup, folder
):
    held = Held(
        catalogue, "backup.workflow.start", {"workflow_id": backup.save("nightly")}
    )
    lent = held.work.store(backup.store)
    assert lent.read_bytes(Location(backup.store, "d.epub")) == b"d" * 1000
    with pytest.raises(JobLeaseLost):
        ClaimedWork(
            WorkerGateway(catalogue.runtime),
            replace(held.claim, lease_token="stale"),
            lambda: None,
        ).store(backup.store)
    with public_client(catalogue.runtime, True) as (client, _):
        with pytest.raises(CoreDispatchError, match="own process"):
            ClaimedWork(WorkerGateway(client), held.claim, lambda: None).store(
                backup.store
            )
    catalogue.repository.request_cancel(held.claim.run_id)
    with pytest.raises(CoreDispatchError):
        held.work.store(backup.store)


def test_started_backup_may_add_builder_settings_and_nothing_else(catalogue, backup):
    workflow = backup.save("nightly")
    held = Held(catalogue, "backup.workflow.start", {"workflow_id": workflow})
    plan = held.work.step("backup.load")["declaration"]
    before = backup.repository.load_checkpoint(workflow)
    for changed in (
        plan | {"output_target": str(backup.root / "elsewhere.sqsh")},
        plan | {"workflow_name": "other"},
        plan | {"sources": plan["sources"][:1]},
        plan | {"verify_after_build": False},
    ):
        with pytest.raises(CoreHandlerError, match="cannot change its plan"):
            held.work.step("backup.prepare", declaration=changed)
    assert backup.repository.load_checkpoint(workflow) == before
    held.work.step(
        "backup.prepare", declaration=plan | {"options": [["compression", "zstd"]]}
    )
    options = backup.repository.load_workflow_declaration(workflow).options
    assert dict(options) == {"compression": "zstd"}


def test_copies_must_be_in_the_chosen_store_and_match_their_asset(
    catalogue, copying, backup
):
    held = Held(catalogue, "ingest.disk.start", copying.payload)
    chosen = held.work.step("copies.destination")["store_uuid"]
    held.work.catalogue(
        {**held.options, "mode": "local", "store_root_uri": str(copying.source)}
    ).begin(None)
    copy = {
        "asset_id": 1,
        "copy_key": "stolen.epub",
        "size": 1,
        "sha256": "0" * 64,
        "state": "verified",
        "problem": None,
    }
    for store, message in ((str(backup.store), "another Store"), (chosen, "")):
        with pytest.raises(CoreHandlerError, match=message):
            held.work.step("copies.record", store_uuid=store, copies=[copy])
    with pytest.raises(CoreHandlerError, match="Too many"):
        held.work.step("copies.record", store_uuid=chosen, copies=[copy] * 11)
    assert replicas(catalogue, "Managed") == {} == replicas(catalogue, "Vault")


def test_plan_and_progress_survive_being_sent(backup):
    """The job rebuilds exactly what the owner saved, and the other way round."""
    from LiuXin_alpha.core.workflow_jobs import backup_workflow_spec_from_mapping
    from LiuXin_alpha.storage.backup.backup_workflow_repository import (
        checkpoint_from_json,
        checkpoint_to_json,
        declaration_from_json,
        declaration_to_json,
    )

    spec = backup.spec("nightly")
    spec["sources"] = spec["sources"][:3]
    workflow = SquashfsBackupWorkflow.from_declaration(
        backup_workflow_spec_from_mapping(spec)
    )
    states = [workflow.progress(), *(workflow.run_next() for _ in range(3))]
    plan = states[0].declaration
    sent = json.loads(json.dumps(declaration_to_json(plan)))
    assert declaration_from_json(sent) == plan
    for number, state in enumerate(states):
        for start in range(number + 1):
            wire = json.loads(json.dumps(checkpoint_to_json(state, reports_from=start)))
            assert len(wire["source_reports"]) == number - start
            assert checkpoint_from_json(states[start], wire) == replace(
                state, updated_at=states[start].updated_at
            )
