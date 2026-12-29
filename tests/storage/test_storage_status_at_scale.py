"""
Check that the state of a library's storage can be told at any size.

It was worked out file by file, and answered with a problem for each. A library of 10,000
books without backups then took over a minute, held everyone else up, and got no answer at
all, as it was too long to send.

Example:
    python -m pytest -q tests/storage/test_storage_status_at_scale.py
"""

from __future__ import annotations

import dataclasses
import os
import random
from collections import Counter
from collections.abc import Iterator
from contextlib import closing, nullcontext
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.storage import api
from LiuXin_alpha.storage.durable_manager import StorageManager
from LiuXin_alpha.storage.storage_manager.file_tally import (
    FIRST_FILES,
    LOOKED_AT,
    tally_catalogue,
    tally_records,
)
from LiuXin_alpha.storage.storage_manager.mixins import operational
from LiuXin_alpha.storage.stores import FilesystemStore

SEPARATION = api.ReplicaSeparationDimension


def _stores(folder: Path) -> list[FilesystemStore]:
    """Make three Stores: two in one building, and one elsewhere with a tag."""
    return [
        FilesystemStore(
            folder / name,
            configuration=dataclasses.replace(
                FilesystemStore(folder / name).configuration,
                store_tags=tags,
                store_failure_domain=domain,
            ),
        )
        for name, tags, domain in (
            ("one", (), "here"),
            ("two", (), "here"),
            ("three", ("offsite",), "there"),
        )
    ]


@pytest.fixture(params=["memory", "SQLite", "SQLite_apsw", "PostgreSQL"])
def manager(request: Any, tmp_path: Path) -> Iterator[StorageManager]:
    """Open a storage manager with or without a catalogue."""
    backend = request.param
    stores = _stores(tmp_path)
    if backend == "memory":
        with StorageManager(stores=stores) as opened:
            yield opened
        return
    metadata = {"database_path": str(tmp_path / "library.sqlite")}
    if backend == "SQLite_apsw":
        pytest.importorskip("apsw")
    if backend == "PostgreSQL":
        url = os.environ.get("LIUXIN_TEST_POSTGRES_URL", "").strip()
        if not url:
            pytest.skip("LIUXIN_TEST_POSTGRES_URL is not configured.")
        metadata = {"postgres_url": url, "schema": f"liuxin_status_{uuid4().hex}"}
    try:
        with (
            Database(
                metadata=metadata,
                db_type=backend,
                create=True,
                backup=False,
                enable_storage_manager=False,
                enable_maintenance=False,
            ) as database,
            # Core checks PostgreSQL's schema once for each call, and not at every step.
            getattr(database.driver, "schema_lookup_scope", nullcontext)(),
            StorageManager(db=database, stores=stores) as opened,
        ):
            yield opened
    finally:
        if backend == "PostgreSQL":
            _drop(metadata)


def _drop(metadata: dict[str, str]) -> None:
    from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
        connect_postgres,
    )

    with closing(connect_postgres(metadata, prompt_for_password=False)) as connection:
        with connection, connection.cursor() as cursor:
            cursor.execute(f'DROP SCHEMA IF EXISTS "{metadata["schema"]}" CASCADE')


def _record(manager: StorageManager, replica: Any, state: api.ReplicaState) -> None:
    """Record a state for a Replica, as an audit does."""
    manager._replicas[replica.replica_id] = dataclasses.replace(
        replica, observation=dataclasses.replace(replica.observation, state=state)
    )


def _judged_one_by_one(manager: StorageManager) -> Counter[tuple[str, str]]:
    """Count policy problems by assessing every Asset."""
    found: Counter[tuple[str, str]] = Counter()
    for asset in manager.iter_digital_asset_records():
        assessment = manager.assess_digital_asset(asset.digital_asset_id)
        severity = "error" if assessment.unavailable else "warning"
        if not assessment.replication_satisfied:
            found["replication_policy_violation", severity] += 1
        if not assessment.backup_satisfied:
            found["backup_policy_violation", severity] += 1
    return found


@pytest.mark.parametrize("seed", range(3))
def test_counting_agrees_with_judging_each_file(
    manager: StorageManager, monkeypatch: pytest.MonkeyPatch, seed: int
) -> None:
    """Any mix of copies, modes, states, policies and Stores gives the same answer."""
    chance = random.Random(seed)
    stores = [store.store_ref for store in manager.iter_stores()]
    replication = [None] + [
        manager.create_replication_policy(policy).replication_policy_id
        for policy in (
            api.ReplicationPolicy("two", min_copies=2),
            api.ReplicationPolicy(
                "apart", min_copies=2, distinct_by=(SEPARATION.FAILURE_DOMAIN,)
            ),
        )
    ]
    backup = [None] + [
        manager.create_backup_policy(policy).backup_policy_id
        for policy in (
            api.BackupPolicy("offsite", required_store_tags=frozenset({"offsite"})),
            api.BackupPolicy("archive", mode=api.ReplicaMode.ARCHIVE),
        )
    ]
    for number in range(30):
        first, *others = chance.sample(stores, chance.randint(1, 3))
        added = manager.ingest_bytes(
            f"book {number}".encode(), preferred_store_ref=first, verify=True
        )
        asset_id = added.asset_record.digital_asset_id
        for other in others:
            manager.replicate_digital_asset(
                asset_id,
                destination_store_ref=other,
                mode=chance.choice(
                    [
                        api.ReplicaMode.ACTIVE,
                        api.ReplicaMode.BACKUP,
                        api.ReplicaMode.ARCHIVE,
                    ]
                ),
            )
        manager.set_digital_asset_replication_policy(
            asset_id, chance.choice(replication)
        )
        manager.set_digital_asset_backup_policy(asset_id, chance.choice(backup))
        for replica in tuple(manager.iter_replica_records(digital_asset_id=asset_id)):
            if chance.random() < 0.4:
                _record(manager, replica, chance.choice(list(api.ReplicaState)))
    offline = manager.get_store(chance.choice(stores))
    status = dataclasses.replace(offline.status(), available=False)
    monkeypatch.setattr(offline, "status", lambda *a, **k: status)

    found = manager.get_operational_status()

    expected = _judged_one_by_one(manager)
    assert expected
    counted: Counter[tuple[str, str]] = Counter()
    for problem in found.issue_counts:
        if problem.code.endswith("policy_violation"):
            counted[problem.code, problem.severity.value] += problem.count
    assert counted == expected
    assert expected == Counter(
        (issue.code, issue.severity.value)
        for issue in found.issues
        if issue.code.endswith("policy_violation")
    )
    count, finish = manager.policy_violation_steps()
    violations, total = finish(count())
    assert total == len(violations)
    listed: Counter[tuple[str, str]] = Counter()
    for asset_id, report in violations:
        assert manager.file_policies(asset_id) == report
        assert report.problem is None and report.replication and report.backup
        severity = "warning" if report.readable else "error"
        for name, standing in (
            ("replication", report.replication),
            ("backup", report.backup),
        ):
            assert standing.counted <= min(standing.healthy, standing.target)
            if not standing.meets_minimum:
                listed[f"{name}_policy_violation", severity] += 1
    assert listed == expected
    broken = {asset_id for asset_id, _report in violations}
    for asset in manager.iter_digital_asset_records():
        kept = manager.file_policies(asset.digital_asset_id).kept
        assert kept is (asset.digital_asset_id not in broken)

    replicas = tuple(manager.iter_replica_records())
    live = [copy for copy in replicas if copy.state is not api.ReplicaState.DELETED]
    assert found.usage is not None
    assert {store.store_ref: store.replicas for store in found.usage.stores} == Counter(
        copy.location.store_ref for copy in live
    )
    from_records = tally_records(tuple(manager.iter_digital_asset_records()), replicas)
    assert from_records.usage() == found.usage
    if manager.db is not None:
        for page in (1, 7, 2000):
            from_columns = tally_catalogue(manager.db.macros, page=page)
            assert from_columns.groups == from_records.groups


def test_a_long_list_of_problems_is_cut_short_but_counted(
    manager: StorageManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nothing here has a backup, as in most libraries."""
    files = FIRST_FILES + 10
    store = next(iter(manager.iter_stores()))
    for number in range(files):
        manager.ingest_bytes(
            f"book {number}".encode(),
            preferred_store_ref=store.store_ref,
            verify=True,
        )
    looked: list[Any] = []
    stat = store.stat
    monkeypatch.setattr(
        store, "stat", lambda place: looked.append(place) or stat(place)
    )

    status = manager.get_operational_status()

    assert [(found.code, found.count) for found in status.issue_counts] == [
        ("backup_policy_violation", files)
    ]
    listed = status.issues_for("backup_policy_violation")
    assert len(listed) == FIRST_FILES
    assert [issue.digital_asset_id for issue in listed] == sorted(
        asset.digital_asset_id for asset in manager.iter_digital_asset_records()
    )[:FIRST_FILES]
    assert [(found.action, found.count) for found in status.action_counts] == [
        ("plan_backup", files)
    ]
    assert len(status.recovery_actions) == FIRST_FILES
    assert not status.healthy
    assert len(looked) == LOOKED_AT


def test_violations_are_paged_past_the_first_of_a_kind(manager: StorageManager) -> None:
    """A status remembers 100 files of each kind, and a page can start after those."""
    store = next(iter(manager.iter_stores()))
    added = [
        manager.ingest_bytes(
            f"book {number}".encode(), preferred_store_ref=store.store_ref, verify=True
        ).asset_record.digital_asset_id
        for number in range(FIRST_FILES + 10)
    ]
    # A second kind, so that one page has to mix them.
    for asset_id in added[::3]:
        [replica] = manager.iter_replica_records(digital_asset_id=asset_id)
        _record(manager, replica, api.ReplicaState.CORRUPT)
    listed: list[int] = []
    while True:
        count, finish = manager.policy_violation_steps(offset=len(listed), limit=40)
        page, total = finish(count())
        assert total == len(added)
        if not page:
            break
        listed.extend(asset_id for asset_id, _report in page)
    assert listed == sorted(added)


def test_a_store_which_cannot_be_shared_is_not_read_while_counting(
    manager: StorageManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Others may use it meanwhile, so its files are looked at afterwards."""
    first, second, _third = manager.iter_stores()
    for store in (first, second):
        manager.ingest_bytes(
            store.store_ref.bytes, preferred_store_ref=store.store_ref, verify=True
        )
    shared = first.capabilities
    alone = dataclasses.replace(shared, concurrency=type(shared.concurrency)())
    monkeypatch.setattr(
        type(first),
        "capabilities",
        property(lambda store: alone if store is first else shared),
    )

    count, finish = manager.operational_status_steps()
    files = count()
    assert first.store_ref not in files.looks and files.looks[second.store_ref]
    finish(files)
    assert files.looks[first.store_ref].looked_at == 1


def test_a_store_whose_disk_is_not_mounted_is_noticed(
    manager: StorageManager, tmp_path: Path
) -> None:
    """Its empty folder is still there, so the Store itself says that all is well."""
    store = next(iter(manager.iter_stores()))
    for number in range(LOOKED_AT + 5):
        manager.ingest_bytes(
            f"book {number}".encode(), preferred_store_ref=store.store_ref, verify=True
        )
    assert not manager.get_operational_status().issues_for("store_files_missing")

    for file in (tmp_path / store.configuration.store_name).rglob("*"):
        if file.is_file():
            file.unlink()

    status = manager.get_operational_status()
    [issue] = status.issues_for("store_files_missing")
    assert issue.store_ref == store.store_ref
    assert issue.severity is api.StorageOperationalSeverity.ERROR
    assert f"{LOOKED_AT} of {LOOKED_AT} files" in issue.message
    assert {action.action for action in status.recovery_actions} >= {"verify_replica"}


def test_every_problem_can_be_listed_in_pages(
    manager: StorageManager, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The pages hold what the status counts, whether they end early or not."""
    monkeypatch.setattr(operational, "FILES_A_PAGE", 4)
    store = next(iter(manager.iter_stores()))
    added = [
        manager.ingest_bytes(
            f"book {number}".encode(), preferred_store_ref=store.store_ref, verify=True
        )
        for number in range(11)
    ]
    for book in added[5:7]:
        _record(manager, book.replica_record, api.ReplicaState.CORRUPT)

    def pages(**options: Any) -> list[list[api.StorageOperationalIssue]]:
        found, after = [], 0
        while after is not None:
            problems, after = manager.file_problems(after=after, **options)
            found.append(list(problems))
        return found

    counted = manager.get_operational_status()
    listed = [problem for page in pages() for problem in page]
    assert Counter((problem.code, problem.severity) for problem in listed) == Counter(
        {(found.code, found.severity): found.count for found in counted.issue_counts}
    )
    assert sorted(map(repr, listed)) == sorted(map(repr, counted.issues))
    assert [len(page) for page in pages(code="replica_corrupt")] == [0, 2, 0]
    assert max(len(page) for page in pages(limit=1)) == 3  # One file has all three.
