"""
Check that counting a library's files doesn't hold its other clients up.

Example:
    python -m pytest -q tests/core/test_storage_status_beside_others.py
"""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from typing import Any

import pytest

from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.storage.storage_manager import file_tally


@pytest.mark.parametrize("question", ["storage.status", "storage.reconcile.plan", "storage.policy.violations"])
def test_others_are_served_while_files_are_counted(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, question: str
) -> None:
    """Counting takes 25 s at a million books, and nobody else has to wait for it."""
    counting, served = Event(), Event()
    count = file_tally.tally_catalogue

    def slowly(*args: Any, **options: Any) -> Any:
        counting.set()
        assert served.wait(30)
        return count(*args, **options)

    monkeypatch.setattr(file_tally, "tally_catalogue", slowly)
    core = create_core(
        database_path=str(tmp_path / "library.sqlite"),
        create=True,
        durable_job_path=str(tmp_path / "jobs"),
    )
    try:
        with ThreadPoolExecutor(2) as clients:
            asked = clients.submit(core.query, question, {})
            assert counting.wait(30)
            other = clients.submit(
                core.command,
                "admin.row.create",
                {"table": "tags", "values": {"tag": "Gothic"}},
            )
            try:
                other.result(timeout=20)
            finally:
                served.set()
            assert asked.result(timeout=30).get("healthy", True) is True
    finally:
        core.shutdown()
