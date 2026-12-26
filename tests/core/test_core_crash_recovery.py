"""Kill the process which owns a catalogue, and prove the next one loses nothing.

Every case runs a real owning Core in another process, with its own HTTP server and
durable worker. ``tests/support/core_crash.py`` stops it at a named step; the parent
checks what is durable from outside, kills it, and starts another. The recovered
catalogue is compared with one which was never interrupted.

Run through ``scripts/run_core_torture_tests.py --scope crash``. This tests process
death, not power loss, and repeatable effects, not exactly-once execution in general.
"""

import json
import os
import random
import subprocess
import sys
import threading
import time
from collections import Counter
from dataclasses import asdict, replace

import pytest

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.core.worker_gateway import (
    MetadataBookBatch,
    WorkerClaim,
    WorkerGateway,
)
from tests.support import core_crash
from tests.support.core_crash import (
    AFTER_COMMIT_HOLDS,
    APPLY,
    BEFORE_COMMIT_HOLDS,
    DELIVERY_HOLDS,
    REPORT_HOLDS,
    WAIT,
)

BACKEND = os.environ.get("LIUXIN_TORTURE_BACKEND", "SQLite")
pytestmark = [
    pytest.mark.skipif(
        os.environ.get("LIUXIN_CORE_TORTURE") != "1",
        reason="use scripts/run_core_torture_tests.py for process deadlines and evidence",
    ),
]
BOOKS = 3
UNFINISHED = (None, "queued", "leased", "running")
SUBMISSION = "crash-application"


@pytest.fixture(scope="module")
def template(tmp_path_factory):
    if BACKEND == "PostgreSQL":
        assert os.environ.get("LIUXIN_TEST_POSTGRES_URL"), (
            "PostgreSQL crash recovery needs LIUXIN_TEST_POSTGRES_URL"
        )
    root = tmp_path_factory.mktemp("crash-template")
    with core_crash.library_template(BACKEND, root, BOOKS) as library:
        yield library


@pytest.fixture
def library(template, tmp_path):
    with core_crash.library_copy(template, tmp_path / "library") as copy:
        yield copy


def apply_command(library, identity=SUBMISSION, **changes):
    return CoreCommand(
        APPLY,
        {
            "plan_path": str(library.plan),
            "report_path": str(library.report),
            "books_in_result": True,
            **changes,
        },
        command_id=identity,
    )


def finished(client, identity=SUBMISSION):
    """Follow a submission through its automatic retries to a final state.

    An interrupted attempt is final only once recovery has declined to continue it,
    which this reports as ``held``.
    """
    deadline = time.monotonic() + WAIT
    while time.monotonic() < deadline:
        outcome = client.query("commands.outcome", {"command_id": identity})
        state = outcome.get("job_state")
        if state == "aborted":
            job = client.query("jobs.get", {"job_id": outcome["current_job_id"]})
            if job["job"]["durable"]["recovery_state"] == "held":
                return {**outcome, "job_state": "held"}
        elif state not in UNFINISHED:
            return outcome
        time.sleep(0.05)
    raise AssertionError(f"Job did not finish: {outcome}")


def retry(client, job_id):
    """Repeat a job as a person who has checked what it already did."""
    client.command(
        "jobs.retry", {"job_id": job_id, "acknowledge_possible_effects": True}
    )


def patiently(call):
    """Repeat a call which the listener refused before running it."""
    deadline = time.monotonic() + WAIT
    while True:
        try:
            return call()
        except RemoteProxyError as error:
            if error.code != "capacity_exhausted" or time.monotonic() > deadline:
                raise
            time.sleep(0.02)


@pytest.fixture(scope="module")
def uninterrupted(template, tmp_path_factory):
    """Record what the same work leaves when nothing goes wrong."""
    root = tmp_path_factory.mktemp("crash-control")
    with core_crash.library_copy(template, root) as library:
        with library.owner() as owner:
            client = owner.client()
            client.execute_command(apply_command(library))
            assert finished(client)["job_state"] == "succeeded"
            owner.stop()
        books = library.books()
        assert len(books) == BOOKS
        assert [title for title, *_ in books] == [
            f"Crash Book {number:03}" for number in range(BOOKS)
        ]
        # The comparison is only as good as this description of one whole book.
        assert all(all(parts) for parts in books)
        yield {
            "books": books,
            "counts": library.counts(),
            "canonical": library.canonical(),
            "receipts": set(library.receipts()),
            "report": json.loads(library.report.read_text())["books"],
        }


def comparable(report):
    """Drop row IDs from a report where a rolled-back book leaves a gap in them."""
    if BACKEND != "PostgreSQL":
        return report
    return [
        {
            key: value
            for key, value in book.items()
            if key not in ("work_id", "manifestation_ids", "item_ids")
        }
        for book in report
    ]


def assert_report(library, uninterrupted):
    books = json.loads(library.report.read_text())["books"]
    assert comparable(books) == comparable(uninterrupted["report"])


def assert_recovered(library, uninterrupted):
    """Compare durable state with the run which was never interrupted."""
    library.assert_sound()
    assert library.books() == uninterrupted["books"]
    assert library.counts() == uninterrupted["counts"]
    assert set(library.receipts()) == uninterrupted["receipts"]
    assert all(
        receipt["state"] == "succeeded" for receipt in library.receipts().values()
    )
    if BACKEND != "PostgreSQL":
        # Rolled-back identities are reused here, so even row IDs must agree.
        # PostgreSQL sequences keep their gaps, which books() looks through.
        recovered = library.canonical()
        assert {
            table: (recovered[table] - rows, rows - recovered[table])
            for table, rows in uninterrupted["canonical"].items()
            if recovered[table] != rows
        } == {}


def assert_cache_matches(client, library):
    """The reopened Core must serve exactly the durable books."""
    titles = [title for (title,) in library.rows("SELECT work_title FROM works")]
    served = []
    for offset in range(0, len(titles) + 1, 100):
        page = client.query("metadata.search", {"offset": offset, "limit": 100})
        assert page["total_count"] == len(titles)
        found = client.query(
            "metadata.read_many",
            {"entity_ids": [entry["entity_id"] for entry in page["references"]]},
        )
        served += [entity["work"]["work_title"] for entity in found["entities"]]
    assert sorted(served) == sorted(titles)


def claim_of(library, run):
    """Rebuild the claim of whichever worker holds ``run``."""
    from LiuXin_alpha.jobs.repository import JobRepository

    options = json.loads(run["payload_json"])
    return WorkerClaim(
        options["library_uuid"],
        JobRepository(library.ledger).ledger_uuid,
        run["job_run_id"],
        run["worker_id"],
        run["lease_token"],
    )


def batches_of(library, run):
    """Rebuild every book batch an application submits."""
    options = json.loads(run["payload_json"])["kwargs"]
    plan = json.loads(library.plan.read_text())
    return [
        MetadataBookBatch(
            options["application_id"],
            options["plan_digest"],
            position,
            plan["store"],
            book,
        )
        for position, book in enumerate(plan["books"])
    ]


HOLDS = [
    *((hold, 1, 0) for hold in DELIVERY_HOLDS),
    # The first book is durable; the second is caught at each step in turn.
    *((hold, 2, 1) for hold in BEFORE_COMMIT_HOLDS),
    *((hold, 2, 2) for hold in AFTER_COMMIT_HOLDS),
    *((hold, 1, BOOKS) for hold in REPORT_HOLDS),
]


@pytest.mark.parametrize("hold,visit,durable", HOLDS, ids=[hold for hold, *_ in HOLDS])
def test_killed_owner_leaves_whole_books_and_finishes_each_once(
    library, uninterrupted, hold, visit, durable
):
    with library.owner(hold=hold, visit=visit) as owner:
        client = owner.client()
        accepted = client.execute_command(apply_command(library)).result
        owner.wait_held()
        # From outside the process: whole books with receipts, or nothing.
        assert library.books() == uninterrupted["books"][:durable]
        before = library.receipts()
        assert len(before) == durable
        interrupted = library.runs()
        owner.kill()
    assert library.books() == uninterrupted["books"][:durable]
    assert library.receipts() == before
    library.expire_leases()

    with library.owner() as owner:
        client = owner.client()
        # The caller lost its connection too, and may well submit again.
        again = client.execute_command(apply_command(library)).result
        assert {**again, "job_id": None} == {**accepted, "job_id": None}
        outcome = finished(client)
        assert outcome["job_state"] == "succeeded", outcome
        assert_cache_matches(client, library)

        if interrupted and hold not in DELIVERY_HOLDS and hold != "after_success":
            # The dead worker comes back late, with a claim it no longer holds.
            late = interrupted[0]
            assert late["state"] == "running"
            for batch in batches_of(library, late):
                with pytest.raises(RemoteProxyError):
                    WorkerGateway(client).submit(claim_of(library, late), batch)
        owner.stop()

    assert_recovered(library, uninterrupted)
    # A receipt is written once; recovery reads it and never rewrites it.
    after = library.receipts()
    assert {identity: after[identity] for identity in before} == before
    assert_report(library, uninterrupted)
    states = [run["state"] for run in library.runs()]
    assert states == (
        ["succeeded"]
        if hold in DELIVERY_HOLDS or hold == "after_success"
        else ["aborted", "succeeded"]
    )


def test_repeated_crashes_are_held_for_a_person_then_finish_once(
    library, uninterrupted
):
    """Automatic recovery gives up on a job which keeps dying; a retry completes it."""
    crashes = 0
    while True:
        # Always die inside the first unfinished book, so no attempt makes progress.
        with library.owner(hold="mid_book") as owner:
            client = owner.client()
            if not crashes:
                client.execute_command(apply_command(library))
            deadline = time.monotonic() + WAIT
            while not owner._held.exists():
                assert time.monotonic() < deadline and crashes < 10
                runs = library.runs()
                if runs and runs[-1]["recovery_state"] == "held":
                    break
                time.sleep(0.05)
            else:
                assert library.books() == [] and library.receipts() == {}
                owner.kill()
                library.expire_leases()
                crashes += 1
                continue
            owner.stop()
            break
    assert crashes == 4  # One attempt and three automatic continuations.
    assert library.books() == [] and library.receipts() == {}

    with library.owner() as owner:
        client = owner.client()
        held = finished(client)
        assert held["job_state"] == "held"
        job = held["current_job_id"]
        with pytest.raises(RemoteProxyError):
            client.command("jobs.retry", {"job_id": job})
        assert library.books() == []
        retry(client, job)
        assert finished(client)["job_state"] == "succeeded"
        assert_cache_matches(client, library)
        owner.stop()
    assert_recovered(library, uninterrupted)
    assert_report(library, uninterrupted)


def test_failed_report_neither_undoes_nor_repeats_committed_books(
    library, uninterrupted
):
    library.report.mkdir()  # Nothing can write a file here.
    with library.owner() as owner:
        client = owner.client()
        client.execute_command(apply_command(library))
        failed = finished(client)
        assert failed["job_state"] == "failed", failed
        assert library.books() == uninterrupted["books"]
        receipts = library.receipts()
        library.report.rmdir()
        retry(client, failed["current_job_id"])
        assert finished(client)["job_state"] == "succeeded"
        assert library.receipts() == receipts
        # A new application of the same plan is new intent: it finds the files taken.
        client.execute_command(
            apply_command(
                library, "another-application", report_path=str(library.plan) + ".2"
            )
        )
        repeated = finished(client, "another-application")
        assert repeated["execution"]["result"]["summary"]["outcomes"] == {
            "skipped": BOOKS
        }
        owner.stop()
    assert library.books() == uninterrupted["books"]
    assert_report(library, uninterrupted)


WORKER = """
import json, sys, time
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError
from LiuXin_alpha.core.worker_gateway import (
    MetadataBookBatch, WorkerClaim, configure_worker_client, local_gateway,
)
request = json.loads(sys.stdin.readline())
claim = WorkerClaim(**request["claim"])
configure_worker_client(claim.library_uuid, RemoteCoreClient(
    endpoint=request["endpoint"], bearer_token=request["token"], timeout_seconds=60))
gateway = local_gateway(claim.library_uuid)
print("ready", flush=True)
sys.stdin.readline()
answers = []
for batch in request["batches"]:
    while True:
        try:
            answers.append(gateway.submit(claim, MetadataBookBatch(**batch)).result["book"])
            break
        except RemoteProxyError as error:
            if error.code != "capacity_exhausted":
                raise
            time.sleep(0.02)
print(json.dumps(answers), flush=True)
"""


def test_live_claim_is_the_only_way_in_and_each_book_goes_in_once(
    library, uninterrupted
):
    """Two worker processes and many threads submit the same books under one claim."""
    with library.owner(hold="before_submit") as owner:
        client = owner.client()
        client.execute_command(apply_command(library))
        owner.wait_held()
        (run,) = library.runs()
        claim, batches = claim_of(library, run), batches_of(library, run)
        gateway = WorkerGateway(client)
        tampered = replace(
            batches[0], book={**batches[0].book, "title": "Never reviewed"}
        )
        for bad_claim, batch in (
            (replace(claim, lease_token="0" * 32), batches[0]),
            (replace(claim, worker_id="somebody-else"), batches[0]),
            (replace(claim, library_uuid="another-library"), batches[0]),
            (replace(claim, ledger_uuid="another-ledger"), batches[0]),
            (replace(claim, run_id=claim.run_id + 1), batches[0]),
            (claim, tampered),
            (claim, replace(batches[0], position=1)),
            (claim, replace(batches[0], application_id="another-application")),
            (claim, replace(batches[0], plan_digest="0" * 64)),
        ):
            with pytest.raises(RemoteProxyError):
                gateway.submit(bad_claim, batch)
        assert library.books() == [] and library.receipts() == {}

        workers = []
        for order in (batches, batches[::-1]):
            worker = subprocess.Popen(
                [sys.executable, "-c", WORKER],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                text=True,
                env={
                    **os.environ,
                    "PYTHONPATH": str(core_crash.application_root()),
                },
            )
            worker.stdin.write(
                json.dumps(
                    {
                        "claim": asdict(claim),
                        "batches": [asdict(batch) for batch in order],
                        "endpoint": client.endpoint,
                        "token": core_crash.TOKEN,
                    }
                )
                + "\n"
            )
            worker.stdin.flush()
            workers.append(worker)
        try:
            for worker in workers:
                assert worker.stdout.readline().strip() == "ready"
            answers, errors = [], []

            def submit(batch):
                try:
                    answers.append(
                        patiently(lambda: gateway.submit(claim, batch)).result["book"]
                    )
                except BaseException as error:
                    errors.append(error)

            threads = [
                threading.Thread(target=submit, args=(batch,), daemon=True)
                for batch in batches * 4
            ]
            for worker in workers:
                worker.stdin.write("go\n")
                worker.stdin.flush()
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(WAIT)
            assert not errors, errors
            for worker in workers:
                answers += json.loads(worker.stdout.readline())
                assert worker.wait(timeout=30) == 0
        finally:
            for worker in workers:
                if worker.poll() is None:
                    worker.kill()
                    worker.wait(timeout=10)
        # Everyone who asked about a book was told about the same one.
        assert len(answers) == BOOKS * 6
        by_book = {}
        for answer in answers:
            assert answer["outcome"] == "created", answer
            assert by_book.setdefault(answer["index"], answer) == answer
        assert len(by_book) == BOOKS
        # Submission order raced, so compare the books rather than their row IDs.
        assert library.books() == uninterrupted["books"]
        assert library.counts() == uninterrupted["counts"]

        # Changed content cannot borrow an identity whose book is already in.
        with pytest.raises(RemoteProxyError):
            gateway.submit(claim, tampered)
        client.command("jobs.cancel", {"job_id": f"durable:{claim.ledger_uuid}:1"})
        with pytest.raises(RemoteProxyError):
            gateway.submit(claim, batches[0])
        owner.kill()
    library.expire_leases()
    with library.owner() as owner:
        client = owner.client()
        for batch in batches:
            outcome = client.query("commands.outcome", {"command_id": batch.batch_id})
            assert outcome["state"] == "succeeded"
            with pytest.raises(RemoteProxyError):
                WorkerGateway(client).submit(claim, batch)
        assert_cache_matches(client, library)
        # Cancelled work stays cancelled; a restart must not revive it.
        time.sleep(3)
        assert [run["state"] for run in library.runs()] == ["aborted"]
        owner.stop()
    assert library.books() == uninterrupted["books"]


def test_one_of_many_processes_takes_over_a_dead_owner(library):
    with library.owner() as owner:
        client = owner.client()
        client.execute_command(
            CoreCommand(
                "metadata.create", {"data": {"title": "Kept"}}, command_id="kept"
            )
        )
        owner.kill()
    rivals = [library.owner(start_jobs=False) for _ in range(5)]
    try:
        deadline = time.monotonic() + WAIT
        while sum(rival.process.poll() is not None for rival in rivals) < 4:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        (winner,) = [rival for rival in rivals if rival.process.poll() is None]
        for rival in rivals:
            if rival is not winner:
                assert rival.process.returncode == 1
                assert "CatalogueOwnedError" in rival.log.read_text()
        client = winner.client()
        assert client.query("metadata.search", {})["total_count"] == 1
        client.command("metadata.create", {"data": {"title": "Second"}})
        winner.stop()
    finally:
        for rival in rivals:
            rival.__exit__()
    assert [title for title, *_ in library.books()] == ["Kept", "Second"]


CLIENTS = int(os.environ.get("LIUXIN_TORTURE_CLIENTS", "4"))
ROUNDS = int(os.environ.get("LIUXIN_TORTURE_ROUNDS", "3"))
SEED = int(os.environ.get("LIUXIN_TORTURE_SEED", "0"))
STORM_BOOKS = 8


@pytest.fixture(scope="module")
def storm_template(tmp_path_factory):
    root = tmp_path_factory.mktemp("storm-template")
    with core_crash.library_template(BACKEND, root, STORM_BOOKS) as library:
        yield library


def test_random_kills_never_lose_an_acknowledged_write_or_repeat_one(
    storm_template, tmp_path
):
    """Kill a busy owner at random moments, over and over, while clients write to it.

    Atomic commands must be all or nothing, and resolvable by their ID. A command
    whose effects cannot be journalled with it may be left unresolved, but must never
    run twice. The import running underneath must finish with every book exactly once.
    The seed fixes the moments and the inputs, not what the processes were doing.
    """
    chance = random.Random(SEED)
    atomic: dict[str, CoreCommand] = {}
    observed: dict[str, CoreCommand] = {}
    acknowledged: dict[str, object] = {}

    def write(owner, index, round_number, stopped):
        client, number = owner.client(), 0
        while not stopped.is_set():
            name = f"r{round_number}c{index}n{number}"
            number += 1
            if number % 3:
                command = CoreCommand(
                    "metadata.create", {"data": {"title": f"Storm {name}"}}, name
                )
                atomic[name] = command
            else:
                command = CoreCommand(
                    "catalog.entity.create",
                    {"repository": "tags", "data": {"tag": f"storm {name}"}},
                    name,
                )
                observed[name] = command
            try:
                acknowledged[name] = client.execute_command(command).result
            except RemoteProxyError as error:
                if error.code == "capacity_exhausted":
                    time.sleep(0.01)
                elif not stopped.wait(0.5):
                    # Only the kill may break a connection; it sets this first.
                    raise

    def resolve(client, library):
        """Compare what callers were told with what the next owner found."""
        titles = Counter(t for (t,) in library.rows("SELECT work_title FROM works"))
        tags = Counter(t for (t,) in library.rows("SELECT tag FROM tags"))
        for name, command in atomic.items():
            state = client.query("commands.outcome", {"command_id": name})["state"]
            present = titles[f"Storm {name}"]
            assert (state, present) in (("succeeded", 1), ("not_found", 0)), name
            assert present or name not in acknowledged, name
            receipt = client.execute_command(command).result
            assert acknowledged.setdefault(name, receipt)["result"] == receipt["result"]
        for name, command in observed.items():
            state = client.query("commands.outcome", {"command_id": name})["state"]
            present = tags[f"storm {name}"]
            assert present <= 1, name
            if name in acknowledged:
                assert (state, present) == ("succeeded", 1), name
            elif state == "in_progress":
                with pytest.raises(RemoteProxyError) as refusal:
                    client.execute_command(command)
                assert refusal.value.code == "command_unresolved", name
            else:
                assert (state, present) in (("succeeded", 1), ("not_found", 0)), name
        for name, command in list(observed.items()):
            if (
                client.query("commands.outcome", {"command_id": name})["state"]
                == "not_found"
            ):
                acknowledged[name] = client.execute_command(command).result
        assert set(library.rows("SELECT work_title FROM works")) >= {
            (f"Storm {name}",) for name in atomic
        }

    with core_crash.library_copy(storm_template, tmp_path / "library") as library:
        kills = 0
        for round_number in range(ROUNDS):
            with library.owner() as owner:
                client = owner.client()
                if not round_number:
                    client.execute_command(apply_command(library))
                resolve(client, library)
                outcome = client.query("commands.outcome", {"command_id": SUBMISSION})
                if outcome.get("job_state") == "aborted":
                    job = client.query(
                        "jobs.get", {"job_id": outcome["current_job_id"]}
                    )
                    if job["job"]["durable"]["recovery_state"] == "held":
                        retry(client, outcome["current_job_id"])
                stopped, errors = threading.Event(), []

                def run(
                    index,
                    owner=owner,
                    number=round_number,
                    stopped=stopped,
                    errors=errors,
                ):
                    try:
                        write(owner, index, number, stopped)
                    except BaseException as error:
                        errors.append(error)

                threads = [
                    threading.Thread(target=run, args=(index,), daemon=True)
                    for index in range(min(CLIENTS, 8))
                ]
                for thread in threads:
                    thread.start()
                time.sleep(chance.uniform(0.2, 4.0))
                stopped.set()
                owner.kill()
                kills += 1
                for thread in threads:
                    thread.join(30)
                assert not errors, errors
                assert not any(thread.is_alive() for thread in threads)
            library.assert_sound()
            # Each imported book is whole and has its receipt, or neither exists.
            imported = [b for b in library.books() if b[0].startswith("Crash Book")]
            assert len(imported) == len(library.receipts())
            assert all(all(parts) for parts in imported)
            library.expire_leases()
        assert kills == ROUNDS and acknowledged

        with library.owner() as owner:
            client = owner.client()
            resolve(client, library)
            while (outcome := finished(client))["job_state"] == "held":
                retry(client, outcome["current_job_id"])
            assert outcome["job_state"] == "succeeded", outcome
            assert_cache_matches(client, library)
            owner.stop()
        library.assert_sound()
        titles = Counter(t for (t,) in library.rows("SELECT work_title FROM works"))
        assert titles == Counter(
            [f"Storm {name}" for name in atomic]
            + [f"Crash Book {number:03}" for number in range(STORM_BOOKS)]
        )
        attached = library.rows(
            "SELECT digital_asset_item_link_digital_asset_id FROM digital_asset_item_links"
        )
        assert (
            len(attached)
            == len(set(attached))
            == len(library.rows("SELECT digital_asset_id FROM digital_assets"))
        )


def test_cancellation_storm_keeps_whole_books_and_a_later_run_completes_them(
    storm_template, tmp_path
):
    """Several clients start, watch and cancel imports of the same files at once."""
    chance = random.Random(SEED)
    with core_crash.library_copy(storm_template, tmp_path / "library") as library:
        with library.owner() as owner:
            client = owner.client()

            def disrupt(index, delay, outcomes):
                mine = owner.client()
                identity = f"cancelled-{index}"
                patiently(
                    lambda: mine.execute_command(
                        apply_command(
                            library,
                            identity,
                            report_path=str(library.report) + f".{index}",
                        )
                    )
                )
                time.sleep(delay)
                while True:
                    outcome = patiently(
                        lambda: mine.query("commands.outcome", {"command_id": identity})
                    )
                    if outcome.get("current_job_id"):
                        break
                    time.sleep(0.02)
                patiently(
                    lambda: mine.command(
                        "jobs.cancel", {"job_id": outcome["current_job_id"]}
                    )
                )
                patiently(lambda: mine.query("jobs.list", {"limit": 50}))
                outcomes[index] = finished(mine, identity)["job_state"]

            outcomes: dict[int, str] = {}
            errors: list[BaseException] = []

            def run(index):
                try:
                    disrupt(index, chance.uniform(0.0, 3.0), outcomes)
                except BaseException as error:
                    errors.append(error)

            threads = [
                threading.Thread(target=run, args=(index,), daemon=True)
                for index in range(min(CLIENTS, 6))
            ]
            for thread in threads:
                thread.start()
            for thread in threads:
                thread.join(WAIT)
            assert not errors, errors
            assert set(outcomes) == set(range(len(threads)))
            assert set(outcomes.values()) <= {"cancelled", "succeeded"}, outcomes
            partial = library.books()
            assert all(all(parts) for parts in partial)
            # Whatever they left, one uninterrupted run supplies exactly the rest.
            client.execute_command(apply_command(library))
            final = finished(client)
            assert final["job_state"] == "succeeded"
            summary = json.loads(library.report.read_text())["summary"]
            assert summary["outcomes"].get("created", 0) == STORM_BOOKS - len(partial)
            assert summary["outcomes"].get("skipped", 0) == len(partial)
            assert_cache_matches(client, library)
            owner.stop()
        library.assert_sound()
        assert [title for title, *_ in library.books()] == [
            f"Crash Book {number:03}" for number in range(STORM_BOOKS)
        ]
