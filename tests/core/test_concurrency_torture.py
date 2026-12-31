"""Adversarial real-catalogue clients; run through run_core_torture_tests.py.

Seeds reproduce input and delay choices, not OS thread scheduling. Assertions
check durable invariants rather than assuming which client wins a race.
"""

import http.client
import json
import os
import random
import sqlite3
import threading
import time
from contextlib import ExitStack, closing, contextmanager
from dataclasses import replace
from shutil import copyfile
from types import SimpleNamespace
from urllib.parse import urlsplit

import pytest

from LiuXin_alpha.core import CoreHttpDaemon, CoreRuntime
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.proxies.local import LocalCoreClient
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.search_functions import register_search_functions
from tests.core.test_native_metadata_completion import ERRORS, result, step
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.support.core_crash import disposable_database

pytestmark = pytest.mark.skipif(
    os.environ.get("LIUXIN_CORE_TORTURE") != "1",
    reason="use scripts/run_core_torture_tests.py for process deadlines and evidence",
)
CLIENTS = int(os.environ.get("LIUXIN_TORTURE_CLIENTS", "4"))
ROUNDS = int(os.environ.get("LIUXIN_TORTURE_ROUNDS", "3"))
SEED = int(os.environ.get("LIUXIN_TORTURE_SEED", "0"))
BACKEND = os.environ.get("LIUXIN_TORTURE_BACKEND", "SQLite")
CACHE = os.environ.get("LIUXIN_TORTURE_CACHE", "schema_backed")
TRANSPORT = os.environ.get("LIUXIN_TORTURE_TRANSPORT", "local")
TOPOLOGY = os.environ.get("LIUXIN_TORTURE_TOPOLOGY", "shared")
READERS = os.environ.get("LIUXIN_TORTURE_READERS") == "1"


def race(actions, *, salt=0, limit=60):
    """Release all actors together and surface every exception within a deadline."""
    barrier = threading.Barrier(len(actions))
    outcomes = [None] * len(actions)
    errors = [None] * len(actions)

    def run(index, action):
        try:
            barrier.wait(timeout=20)
            time.sleep(random.Random(SEED * 10000 + salt * 100 + index).random() / 1000)
            outcomes[index] = action()
        except BaseException as error:
            errors[index] = error
            barrier.abort()

    threads = [
        threading.Thread(
            target=run, args=(i, action), name=f"torture-{salt}-{i}", daemon=True
        )
        for i, action in enumerate(actions)
    ]
    for thread in threads:
        thread.start()
    deadline = time.monotonic() + limit
    for thread in threads:
        thread.join(max(0, deadline - time.monotonic()))
    assert not [t.name for t in threads if t.is_alive()], (
        f"Actors exceeded {limit} seconds"
    )
    failures = [error for error in errors if error is not None]
    if failures:
        raise BaseExceptionGroup("Concurrent actor failures", failures)
    return outcomes


@pytest.fixture(scope="module")
def postgres_template():
    """Prepare one empty catalogue for tests to copy; None for SQLite."""
    if BACKEND != "PostgreSQL":
        yield None
        return
    url = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
    assert url, "PostgreSQL contention needs LIUXIN_TEST_POSTGRES_URL"
    with disposable_database(url) as (name, private):
        with Database(
            metadata={"postgres_url": private, "schema": "library"},
            db_type=BACKEND,
            create=True,
            repair_bootstrap_rows=False,
            enable_storage_manager=False,
            enable_maintenance=False,
        ):
            pass
        yield url, name


@pytest.fixture
def grant():
    """Say what HTTP clients may do."""
    return CoreTransportPolicy.read_write("torture-writer")


def ask_for_reader(location):
    """Change the setting in a library which nobody has open."""
    if BACKEND == "PostgreSQL":
        import psycopg2

        opened, table = (
            psycopg2.connect(location["postgres_url"]),
            "library.preferences",
        )
    else:
        opened, table = sqlite3.connect(location["database_path"]), "preferences"
    with closing(opened) as connection, connection:
        connection.cursor().execute(
            f"INSERT INTO {table} (preference_key, preference_value) "
            "VALUES ('reader_processes', '2')"
        )


def with_reader(location, jobs):
    """Open a library which has a reader process, and wait until that is ready."""
    ask_for_reader(location)
    core = owned(location, jobs)
    assert core._catalogue_owner.readers.wait_until_ready()
    return core


def owned(location, jobs, cache=CACHE):
    """Open a library which Core closes itself, as programs do."""
    return create_core(
        database_path=location.get("database_path"),
        database_metadata=location,
        db_type=BACKEND,
        cache_type=None if cache == "none" else cache,
        enable_maintenance=False,
        durable_job_path=str(jobs),
        repair_bootstrap_rows=False,
    )


@pytest.fixture
def clients(metadata_template, postgres_template, tmp_path, grant):
    path = tmp_path / "contended.sqlite"
    with ExitStack() as stack:
        if postgres_template is None:
            copyfile(metadata_template, path)
            location = {"database_path": str(path)}
        else:
            _, private = stack.enter_context(disposable_database(*postgres_template))
            location = {"postgres_url": private, "schema": "library"}
        runtimes = []
        if READERS:
            runtimes.append(
                stack.enter_context(with_reader(location, tmp_path / "jobs.sqlite"))
            )
        else:
            database = stack.enter_context(
                Database(
                    metadata=location,
                    db_type=BACKEND,
                    backup=False,
                    repair_bootstrap_rows=False,
                    enable_storage_manager=False,
                    enable_maintenance=False,
                )
            )
            runtimes.append(
                stack.enter_context(
                    CoreRuntime(
                        library=SimpleNamespace(database=database),
                        cache_type=None if CACHE == "none" else CACHE,
                    )
                )
            )
        if TOPOLOGY == "independent":
            from LiuXin_alpha.core.ownership import CatalogueOwnedError

            with pytest.raises(CatalogueOwnedError):
                CoreRuntime(library=SimpleNamespace(database=runtimes[0].database))
        endpoints = []
        if TRANSPORT == "http":
            for runtime in runtimes * (2 if TOPOLOGY == "independent" else 1):
                daemon = CoreHttpDaemon(runtime, policy=grant)
                daemon.start()
                stack.callback(daemon.stop)
                endpoints.append(daemon.base_url)
        actors = [
            RemoteCoreClient(
                endpoint=endpoints[i % len(endpoints)],
                bearer_token="torture-writer",
                timeout_seconds=45,
            )
            if endpoints
            else LocalCoreClient(runtimes[i % len(runtimes)])
            for i in range(CLIENTS)
        ]
        readers = getattr(runtimes[0]._catalogue_owner, "readers", None)
        yield actors, runtimes
        assert (readers is not None) == READERS
        for lane, reader in readers.status().items() if READERS else ():
            assert reader["problem"] is None, (lane, reader)
    if postgres_template is not None:
        return
    # Check canonical persistence again after all services and connections close.
    with sqlite3.connect(path) as connection:
        register_search_functions(connection)
        assert connection.execute("PRAGMA integrity_check").fetchall() == [("ok",)]
        assert connection.execute("PRAGMA foreign_key_check").fetchall() == []


def test_hot_record_batches_have_one_winner_and_no_partial_effects(clients):
    actors, _ = clients
    work = result(actors[0], "metadata.create", data={"title": "Initial"})
    winners = set()
    for round_number in range(ROUNDS):
        snapshots = race(
            [
                lambda client=client: client.query(
                    "metadata.read_for_edit", {"entity_id": work}
                )
                for client in actors
            ],
            salt=round_number * 3,
        )
        assert all(s["revision"] == snapshots[0]["revision"] for s in snapshots)

        def attempt(index, round_number=round_number, snapshots=snapshots):
            title = f"Round{round_number}Actor{index}"
            try:
                result(
                    actors[index],
                    "metadata.batch",
                    expected=[snapshots[index]["revision"]],
                    operations=[
                        step(
                            "work",
                            "metadata.update",
                            entity_id=work,
                            data={"title": title},
                        ),
                        step(
                            "tag",
                            "metadata.shared.create",
                            kind="tags",
                            data={"name": title},
                        ),
                    ],
                )
                return title
            except ERRORS as error:
                assert error.code == "metadata_conflict", (
                    index,
                    error.code,
                    error.details,
                )
                return None

        outcomes = race(
            [lambda i=i: attempt(i) for i in range(CLIENTS)], salt=round_number * 3 + 1
        )
        committed = [title for title in outcomes if title is not None]
        assert len(committed) == 1, outcomes
        winners.add(committed[0])
        for client in actors:
            assert (
                client.query("metadata.read_for_edit", {"entity_id": work})["fields"][
                    "title"
                ]
                == committed[0]
            )
            tags = client.query(
                "metadata.shared.list", {"kind": "tags", "limit": ROUNDS + 1}
            )["records"]
            assert {tag["fields"]["name"] for tag in tags} == winners
            assert (
                client.query(
                    "metadata.search", {"query": f"work.title:{committed[0]}"}
                )["total_count"]
                == 1
            )


def test_simultaneous_retries_and_conflicting_command_ids_execute_once(
    clients, tmp_path
):
    actors, runtimes = clients
    location = dict(runtimes[0].database.metadata)
    for round_number in range(ROUNDS):
        command = CoreCommand(
            "metadata.create", {"data": {"title": f"Once{round_number}"}}
        )
        outcomes = race(
            [
                lambda client=client, command=command: (
                    client.execute_command(command).result
                )
                for client in actors
            ],
            salt=round_number,
        )
        assert len({value["result"] for value in outcomes}) == 1
        assert all(value["persistence"] == "committed" for value in outcomes)
        collision = replace(command, payload={"data": {"title": "Forbidden duplicate"}})

        def collide(client, collision=collision):
            with pytest.raises(ERRORS) as failure:
                client.execute_command(collision)
            assert failure.value.code == "command_conflict"

        race(
            [lambda client=client: collide(client) for client in actors],
            salt=round_number + ROUNDS,
        )
        for client in actors:
            assert (
                client.query("metadata.search", {})["total_count"] == round_number + 1
            )
            saved = client.query("commands.outcome", {"command_id": command.command_id})
            assert saved["effects"] == "committed"
            assert saved["result"]["result"] == outcomes[0]["result"]
    # Release the owner before reopening; two live owners are prohibited.
    runtimes[0].shutdown()
    with (
        owned(location, tmp_path / "jobs.sqlite")
        if READERS
        else CoreRuntime(
            library=SimpleNamespace(database=runtimes[0].database), cache_type=None
        )
    ) as reopened:
        assert (
            reopened.execute_command(command).result["result"] == outcomes[0]["result"]
        )
        assert reopened.query("metadata.search", {})["total_count"] == ROUNDS


def test_rollback_storm_does_not_erase_other_clients_commits(clients):
    actors, _ = clients
    expected = set()
    for round_number in range(ROUNDS):

        def write(index, round_number=round_number):
            title = f"Keep{round_number}Actor{index}"
            if index % 2 == 0:
                result(actors[index], "metadata.create", data={"title": title})
                return title
            command = CoreCommand(
                "metadata.batch",
                {
                    "operations": [
                        step(
                            "first", "metadata.create", data={"title": "Must roll back"}
                        ),
                        step(
                            "fail",
                            "metadata.update",
                            entity_id=999999999,
                            data={"title": "Absent"},
                        ),
                    ]
                },
            )
            for _ in range(2):
                with pytest.raises(ERRORS) as failure:
                    actors[index].execute_command(command)
                assert failure.value.details["operation_index"] == 1
            outcome = actors[index].query(
                "commands.outcome", {"command_id": command.command_id}
            )
            assert outcome["state"] == "failed" and outcome["effects"] == "none"
            return None

        expected.update(
            value
            for value in race(
                [lambda i=i: write(i) for i in range(CLIENTS)], salt=round_number
            )
            if value
        )
        for client in actors:
            seen = []
            # Hydrate pages instead of issuing one search for every historical
            # title: retain exact set checks without quadratic request growth.
            for offset in range(0, len(expected), 100):
                page = client.query("metadata.search", {"offset": offset, "limit": 100})
                assert page["total_count"] == len(expected)
                ids = [reference["entity_id"] for reference in page["references"]]
                entities = client.query("metadata.read_many", {"entity_ids": ids})[
                    "entities"
                ]
                assert all(entity is not None for entity in entities)
                seen.extend(entity["work"]["work_title"] for entity in entities)
            assert len(seen) == len(expected) and set(seen) == expected


def test_concurrent_read_only_requests_return_permission_denials(clients):
    actors, runtimes = clients
    daemon = CoreHttpDaemon(runtimes[0], policy=CoreTransportPolicy())
    daemon.start()
    try:
        reader = RemoteCoreClient(endpoint=daemon.base_url, timeout_seconds=45)
        for round_number in range(ROUNDS):
            command = CoreCommand(
                "metadata.create", {"data": {"title": f"Authorized{round_number}"}}
            )

            def denied(command=command):
                with pytest.raises(RemoteProxyError) as failure:
                    reader.execute_command(command)
                assert failure.value.code == "permission_denied", str(failure.value)

            race(
                [lambda command=command: actors[0].execute_command(command)]
                + [denied] * (CLIENTS - 1),
                salt=round_number,
            )
            denied()  # A durable success must not turn replay into an authority bypass.
            assert (
                reader.query("metadata.search", {})["total_count"] == round_number + 1
            )
    finally:
        daemon.stop()


def test_shutdown_during_a_write_preserves_its_receipt_and_rejects_queued_work(
    clients, monkeypatch
):
    actors, runtimes = clients
    runtime = runtimes[0]
    # Construct the metadata graph before placing the gate inside its write.
    result(actors[0], "metadata.create", data={"title": "Before shutdown"})
    entered, release = threading.Event(), threading.Event()
    command = CoreCommand("metadata.create", {"data": {"title": "In flight"}})
    original = runtime.catalog.works.create
    outcome, errors = [], []

    def held_create(data):
        value = original(data)
        entered.set()
        assert release.wait(20), "Test did not release its transaction"
        return value

    def write():
        try:
            outcome.append(actors[0].execute_command(command).result)
        except BaseException as error:
            errors.append(error)

    def close():
        try:
            runtime.shutdown()
        except BaseException as error:
            errors.append(error)

    monkeypatch.setattr(runtime.catalog.works, "create", held_create)
    writer = threading.Thread(target=write, daemon=True, name="torture-inflight-write")
    closer = threading.Thread(target=close, daemon=True, name="torture-shutdown")
    writer.start()
    try:
        assert entered.wait(10), "Write did not reach its transaction gate"
        closer.start()
        deadline = time.monotonic() + 10
        while not runtime.is_shutdown and time.monotonic() < deadline:
            time.sleep(0.001)
        assert runtime.is_shutdown
        assert closer.is_alive(), (
            "Shutdown returned before its active transaction settled"
        )

        def rejected():
            with pytest.raises(ERRORS) as failure:
                actors[0].command("metadata.create", {"data": {"title": "Rejected"}})
            assert failure.value.code == "core_shutdown"

        race([rejected] * CLIENTS)
    finally:
        release.set()
        writer.join(15)
        if closer.ident is not None:
            closer.join(15)
    assert not writer.is_alive() and not closer.is_alive()
    assert not errors, errors
    assert len(outcome) == 1 and outcome[0]["persistence"] == "committed"
    # Use a new connection and runtime: no closed service or cached receipt is trusted.
    with (
        Database(
            metadata=dict(runtime.database.metadata),
            db_type=BACKEND,
            backup=False,
            repair_bootstrap_rows=False,
            enable_storage_manager=False,
            enable_maintenance=False,
        ) as database,
        CoreRuntime(
            library=SimpleNamespace(database=database), cache_type=None
        ) as reopened,
    ):
        assert reopened.query("metadata.search", {})["total_count"] == 2
        assert (
            reopened.execute_command(command).result["result"] == outcome[0]["result"]
        )
        assert reopened.query("metadata.search", {})["total_count"] == 2


def titles(client, identities):
    entities = client.query("metadata.read_many", {"entity_ids": identities})[
        "entities"
    ]
    return [entity["work"]["work_title"] for entity in entities]


def test_readers_never_see_half_a_batch_or_go_back_in_time(clients):
    """Two Works always change together; every reader must always see them agree."""
    actors, _ = clients
    writer, *others = actors
    pair = [
        result(writer, "metadata.create", data={"title": "Epoch0"}) for _ in range(2)
    ]
    acknowledged, done = [0], threading.Event()
    epochs = ROUNDS * 5

    def write():
        try:
            for epoch in range(1, epochs + 1):
                result(
                    writer,
                    "metadata.batch",
                    operations=[
                        step(
                            f"work{number}",
                            "metadata.update",
                            entity_id=work,
                            data={"title": f"Epoch{epoch}"},
                        )
                        for number, work in enumerate(pair)
                    ],
                )
                acknowledged[0] = epoch
        finally:
            done.set()

    def read(index):
        client, last, seen = others[index], 0, 0
        while not done.is_set() or not seen:
            # Whatever was acknowledged before this question must be in its answer.
            floor = acknowledged[0]
            first, second = titles(client, pair)
            assert first == second, (first, second)
            epoch = int(first.removeprefix("Epoch"))
            assert epoch >= max(floor, last), (epoch, floor, last)
            last, seen = epoch, seen + 1
            if index % 2:
                # Search uses another index over the same published state.
                found = client.query("metadata.search", {"query": "work.title:Epoch"})
                assert found["total_count"] == 2
        assert titles(client, pair) == [f"Epoch{epochs}"] * 2

    race([write, *(lambda i=i: read(i) for i in range(len(others)))])


def test_schema_changes_under_load_never_break_other_clients(clients):
    """An administrator adds fields in process while others read and write."""
    actors, runtimes = clients
    owner = LocalCoreClient(runtimes[0])
    work = result(actors[0], "metadata.create", data={"title": "Fielded"})
    done = threading.Event()

    def administer():
        try:
            for number in range(ROUNDS):
                owner.command(
                    "custom-fields.native.create",
                    {"attachment": "works", "label": f"shelf{number}", "mode": "set"},
                )
        finally:
            done.set()

    def use(index):
        client, count = actors[index], 0
        while not done.is_set() or not count:
            title = f"Schema{index}x{count}"
            made = result(client, "metadata.create", data={"title": title})
            assert titles(client, [work, made]) == ["Fielded", title]
            definitions = client.query("custom-fields.native.definitions", {})
            labels = [entry["label"] for entry in definitions]
            assert labels == [f"shelf{number}" for number in range(len(labels))]
            count += 1
        return count

    created = race([administer, *(lambda i=i: use(i) for i in range(CLIENTS))])[1:]
    definitions = actors[0].query("custom-fields.native.definitions", {})
    assert len(definitions) == ROUNDS
    assert actors[0].query("metadata.search", {})["total_count"] == 1 + sum(created)


@contextmanager
def writer_daemon(runtime):
    daemon = CoreHttpDaemon(
        runtime, policy=CoreTransportPolicy.read_write("torture-writer")
    )
    daemon.start()
    try:
        yield daemon
    finally:
        daemon.stop()


def test_lost_replies_leave_each_command_whole_and_resolvable(clients):
    """Clients vanish after sending; repeating the command ID still runs it once."""
    _, runtimes = clients
    with writer_daemon(runtimes[0]) as daemon:
        host = urlsplit(daemon.base_url).netloc
        client = RemoteCoreClient(
            endpoint=daemon.base_url, bearer_token="torture-writer", timeout_seconds=45
        )
        for round_number in range(ROUNDS):
            commands = [
                CoreCommand(
                    "metadata.create", {"data": {"title": f"Lost{round_number}x{i}"}}
                )
                for i in range(CLIENTS)
            ]

            def vanish(command):
                connection = http.client.HTTPConnection(host, timeout=30)
                connection.request(
                    "POST",
                    "/rpc/command",
                    body=json.dumps(
                        {
                            "name": command.name,
                            "payload": command.payload,
                            "command_id": command.command_id,
                        }
                    ),
                    headers={
                        "Authorization": "Bearer torture-writer",
                        "Content-Type": "application/json",
                    },
                )
                connection.close()

            race(
                [lambda command=command: vanish(command) for command in commands],
                salt=round_number * 2,
            )
            # Some are still running, some have finished, some may never have begun.
            receipts = race(
                [
                    lambda command=command: (
                        patiently(lambda: client.execute_command(command)).result
                    )
                    for command in commands
                ],
                salt=round_number * 2 + 1,
            )
            assert all(receipt["persistence"] == "committed" for receipt in receipts)
            assert len({receipt["result"] for receipt in receipts}) == CLIENTS
            assert (
                client.query("metadata.search", {})["total_count"]
                == (round_number + 1) * CLIENTS
            )


def patiently(call):
    """Repeat a call which the listener refused before running it."""
    deadline = time.monotonic() + 45
    while True:
        try:
            return call()
        except RemoteProxyError as error:
            if error.code != "capacity_exhausted" or time.monotonic() > deadline:
                raise
            time.sleep(0.01)


def test_overload_refuses_work_before_it_starts(clients):
    """More callers than the listener serves: a refusal means nothing happened."""
    _, runtimes = clients
    owner, callers = LocalCoreClient(runtimes[0]), max(20, CLIENTS * 3)
    with writer_daemon(runtimes[0]) as daemon:

        def insist(number):
            client = RemoteCoreClient(
                endpoint=daemon.base_url,
                bearer_token="torture-writer",
                timeout_seconds=45,
            )
            refusals = 0
            for round_number in range(ROUNDS):
                command = CoreCommand(
                    "metadata.create",
                    {"data": {"title": f"Over{round_number}x{number}"}},
                )
                deadline = time.monotonic() + 45
                while True:
                    try:
                        receipt = client.execute_command(command).result
                        break
                    except RemoteProxyError as error:
                        assert error.code == "capacity_exhausted", error
                        assert time.monotonic() < deadline
                        outcome = owner.query(
                            "commands.outcome", {"command_id": command.command_id}
                        )
                        assert outcome["state"] == "not_found"
                        refusals += 1
                        time.sleep(0.01)
                assert receipt["persistence"] == "committed"
            return refusals

        refusals = race([lambda n=n: insist(n) for n in range(callers)])
    assert sum(refusals) > 0, "The listener was never saturated"
    assert owner.query("metadata.search", {})["total_count"] == callers * ROUNDS
