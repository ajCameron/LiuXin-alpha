"""
Check that every question about policies counts copies as ``storage.status`` does.

``storage.policy.violations`` used to count copies which nobody had verified, copies in a Store
which wasn't there, and archive copies as backups, so it missed files which the status reported.

Example:
    python -m pytest -q tests/core/test_policy_answers.py
"""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.storage import api
from LiuXin_alpha.storage.stores import FilesystemStore

KINDS = ("backed up", "unverified", "archived", "elsewhere", "alone")


@pytest.fixture(params=["SQLite", "SQLite_apsw"])
def library(
    request: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[tuple[Any, dict[str, int]]]:
    """Open a library with a file of each kind, whose second copy is what differs."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")
    core = create_core(
        database_path=str(tmp_path / "library.sqlite"),
        db_type=request.param,
        create=True,
        durable_job_path=str(tmp_path / "jobs"),
    )
    try:
        manager = core.library.storage
        live, spare, away = (
            FilesystemStore(tmp_path / name) for name in ("live", "spare", "away")
        )
        for store in (live, spare, away):
            manager.attach_store(store.configuration, store)
        files: dict[str, int] = {}
        for kind in KINDS:
            added = manager.ingest_bytes(
                kind.encode(), preferred_store_ref=live.store_ref, verify=True
            )
            files[kind] = int(added.asset_record.digital_asset_id)
        for kind, store, mode in (
            ("backed up", spare, api.ReplicaMode.BACKUP),
            ("unverified", spare, api.ReplicaMode.BACKUP),
            ("archived", spare, api.ReplicaMode.ARCHIVE),
            ("elsewhere", away, api.ReplicaMode.BACKUP),
        ):
            manager.replicate_digital_asset(
                files[kind], destination_store_ref=store.store_ref, mode=mode
            )
        core.database.macros.execute(
            "UPDATE asset_replicas SET asset_replica_presence_status = 'unverified'"
            " WHERE asset_replica_digital_asset_id = ? AND asset_replica_mode = 'backup'",
            (files["unverified"],),
        )
        gone = dataclasses.replace(away.status(), available=False)
        monkeypatch.setattr(away, "status", lambda *a, **k: gone)
        yield core, files
    finally:
        core.shutdown()


def _counts(core: Any) -> dict[str, int]:
    """Give the number of files with each kind of policy problem, from the status."""
    return {
        found["code"]: found["count"]
        for found in core.query("storage.status", {})["status"]["issue_counts"]
        if found["code"].startswith("backup_policy")
        or found["code"].startswith("policy_")
    }


def test_the_same_copies_count_everywhere(library: tuple[Any, dict[str, int]]) -> None:
    """Only a verified backup in a Store which answers will do."""
    core, files = library
    short = sorted(files[kind] for kind in KINDS if kind != "backed up")

    answer = core.query("storage.policy.violations", {})

    assert [record["asset_id"] for record in answer["records"]] == short
    assert answer["total"] == len(short) and answer["complete"] is True
    assert _counts(core) == {"backup_policy_violation": len(short)}
    for kind, asset_id in files.items():
        state = core.query("storage.policy.assess", {"asset_id": asset_id})
        assert state["backup"]["meets_minimum"] is (kind == "backed up")
        assert state["backup"]["healthy_copies"] == (kind == "backed up")
        assert state["replication"]["meets_target"] is True
        assert core.query("storage.asset.get", {"asset_id": asset_id})["policy"] == (
            state
        )
        if asset_id in short:
            assert state in answer["records"]


def test_pages_join_up(library: tuple[Any, dict[str, int]]) -> None:
    """Each says how many there are in all."""
    core, files = library
    pages = [
        core.query("storage.policy.violations", {"offset": offset, "limit": 3})
        for offset in (0, 3, 6)
    ]
    assert [len(page["records"]) for page in pages] == [3, 1, 0]
    assert [page["complete"] for page in pages] == [False, True, True]
    assert {page["total"] for page in pages} == {len(files) - 1}


def test_a_plan_wants_only_what_is_missing(
    library: tuple[Any, dict[str, int]],
) -> None:
    """It used to suggest one more copy of everything, wanted or not."""
    core, files = library

    def wanted(kind: str) -> list[str]:
        plan = core.query("storage.policy.plan", {"asset_id": files[kind]})
        return [place["mode"] for place in plan["placements"]]

    assert wanted("backed up") == []
    assert wanted("alone") == ["backup"]
    core.command("preferences.set", {"key": "backup_copies", "value": 0})
    assert wanted("alone") == []


def test_a_policy_which_cannot_be_read_is_a_problem_everywhere(
    library: tuple[Any, dict[str, int]], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Nobody can say that such a file is all right, so it's listed with the reason."""
    core, files = library
    manager = core.library.storage
    own = manager.create_backup_policy(api.BackupPolicy("own"))
    manager.set_digital_asset_backup_policy(files["backed up"], own.backup_policy_id)

    def unreadable(_policy_id: int) -> Any:
        raise ValueError("no such rule")

    monkeypatch.setattr(manager, "get_backup_policy_record", unreadable)

    answer = core.query("storage.policy.violations", {})

    [record] = [r for r in answer["records"] if r["problem"] is not None]
    assert record["asset_id"] == files["backed up"]
    assert record["problem"] == "no such rule"
    assert record["backup"]["meets_minimum"] is False
    assert _counts(core)["policy_assessment_failed"] == 1
    with pytest.raises(CoreHandlerError, match="no such rule"):
        core.query("storage.policy.plan", {"asset_id": files["backed up"]})
