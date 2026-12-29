"""
Check that one setting says whether files need backups, everywhere.

``storage.status`` used to want a backup of every file, while ``storage.policy.violations``
wanted none.

Example:
    python -m pytest -q tests/core/test_backup_copies_setting.py
"""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.storage import api
from LiuXin_alpha.storage.stores import FilesystemStore


@pytest.fixture(params=["SQLite", "SQLite_apsw"])
def core(request: Any, tmp_path: Path) -> Iterator[Any]:
    """Open a library with three files, of which one has a backup and one its own policy."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")
    opened = create_core(
        database_path=str(tmp_path / "library.sqlite"),
        db_type=request.param,
        create=True,
        durable_job_path=str(tmp_path / "jobs"),
    )
    try:
        manager = opened.library.storage
        live, spare = (FilesystemStore(tmp_path / name) for name in ("live", "spare"))
        for store in (live, spare):
            manager.attach_store(store.configuration, store)
        added = [
            manager.ingest_bytes(
                f"book {n}".encode(), preferred_store_ref=live.store_ref, verify=True
            ).asset_record.digital_asset_id
            for n in range(3)
        ]
        manager.replicate_digital_asset(
            added[1],
            destination_store_ref=spare.store_ref,
            mode=api.ReplicaMode.BACKUP,
        )
        own = manager.create_backup_policy(api.BackupPolicy("two", min_copies=2))
        manager.set_digital_asset_backup_policy(added[2], own.backup_policy_id)
        yield opened
    finally:
        opened.shutdown()


def _short_of_backups(core: Any) -> list[int]:
    """Ask in each way which files need a backup; they must all say the same."""
    listed = [
        problem["digital_asset_id"]
        for problem in core.query(
            "storage.problems.list", {"code": "backup_policy_violation"}
        )["problems"]
    ]
    counted = sum(
        found["count"]
        for found in core.query("storage.status", {})["status"]["issue_counts"]
        if found["code"] == "backup_policy_violation"
    )
    violations = [
        record["asset_id"]
        for record in core.query("storage.policy.violations", {})["records"]
        if not record["backup"]["meets_minimum"]
    ]
    assets = [
        record.digital_asset_id
        for record in core.library.storage.iter_digital_asset_records()
    ]
    judged = [
        asset
        for asset in assets
        if not core.library.storage.assess_digital_asset(asset).backup_satisfied
    ]
    assessed = [
        asset
        for asset in assets
        if not core.query("storage.policy.assess", {"asset_id": asset})["backup"][
            "meets_minimum"
        ]
    ]
    assert listed == violations == judged == assessed
    assert counted == len(listed)
    return listed


def test_every_answer_goes_by_the_setting(core: Any) -> None:
    """It takes effect at once, and never touches a file with its own policy."""

    def want(copies: Any) -> list[int]:
        core.command("preferences.set", {"key": "backup_copies", "value": copies})
        return _short_of_backups(core)

    without, _with_one, own = (
        record.digital_asset_id
        for record in core.library.storage.iter_digital_asset_records()
    )
    assert _short_of_backups(core) == [without, own]
    assert want(0) == [own]
    assert want("2") == [without, _with_one, own]
    assert want("off") == [own]
    core.command("preferences.delete", {"key": "backup_copies"})
    assert _short_of_backups(core) == [without, own]


def test_a_library_which_wants_no_backups_is_healthy(core: Any) -> None:
    """Without this, a library nobody means to back up could never be healthy."""
    *_others, own = core.library.storage.iter_digital_asset_records()
    core.library.storage.set_digital_asset_backup_policy(own.digital_asset_id, None)
    assert core.query("storage.status", {})["healthy"] is False
    core.command("preferences.set", {"key": "backup_copies", "value": 0})
    assert core.query("storage.status", {})["healthy"] is True


def test_wanting_fewer_backups_never_removes_one(core: Any) -> None:
    """A policy may say that some are too many. This only says how many are needed."""
    manager = core.library.storage
    backed_up = manager.iter_digital_asset_records()
    _first, second, _third = (record.digital_asset_id for record in backed_up)
    core.command("preferences.set", {"key": "backup_copies", "value": 0})
    plan = manager.plan_backup(second)
    assert plan.destination_store_refs == plan.replica_ids_to_remove == ()

    none = manager.create_backup_policy(api.BackupPolicy("none", min_copies=0))
    manager.set_digital_asset_backup_policy(second, none.backup_policy_id)
    assert len(manager.plan_backup(second).replica_ids_to_remove) == 1


@pytest.mark.parametrize("value", [-1, 101, 1.5, True, None, "", "some"])
def test_a_number_which_makes_no_sense_is_refused(core: Any, value: Any) -> None:
    with pytest.raises(CoreHandlerError, match="backup_copies"):
        core.command("preferences.set", {"key": "backup_copies", "value": value})
    assert not core.query("preferences.get", {"key": "backup_copies"})["exists"]
