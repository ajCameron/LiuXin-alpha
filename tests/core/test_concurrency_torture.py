"""Adversarial real-catalogue clients; run through run_core_torture_tests.py.

Seeds reproduce input and delay choices, not OS thread scheduling. Assertions
check durable invariants rather than assuming which client wins a race.
"""

import os
import random
import sqlite3
import threading
import time
from contextlib import ExitStack
from dataclasses import replace
from shutil import copyfile
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import CoreHttpDaemon, CoreRuntime
from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.proxies.local import LocalCoreClient
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient, RemoteProxyError
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.search_functions import register_search_functions
from tests.core.test_native_metadata_completion import ERRORS, result, step
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)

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


def race(actions, *, salt=0):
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
    deadline = time.monotonic() + 60
    for thread in threads:
        thread.join(max(0, deadline - time.monotonic()))
    assert not [t.name for t in threads if t.is_alive()], "Actors exceeded 60 seconds"
    failures = [error for error in errors if error is not None]
    if failures:
        raise BaseExceptionGroup("Concurrent actor failures", failures)
    return outcomes


@pytest.fixture
def clients(metadata_template, tmp_path):
    path = tmp_path / "contended.sqlite"
    copyfile(metadata_template, path)
    with ExitStack() as stack:
        runtimes = []
        for _ in range(1):
            database = stack.enter_context(
                Database(
                    metadata={"database_path": str(path)},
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
                daemon = CoreHttpDaemon(
                    runtime, policy=CoreTransportPolicy.read_write("torture-writer")
                )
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
        yield actors, runtimes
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


def test_simultaneous_retries_and_conflicting_command_ids_execute_once(clients):
    actors, runtimes = clients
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
    with CoreRuntime(
        library=SimpleNamespace(database=runtimes[0].database), cache_type=None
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
