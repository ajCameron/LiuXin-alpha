"""Check that Core leaves its lock alone while there is nothing to do."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core import workflow_delivery
from LiuXin_alpha.core.factory import create_core

Publish = Callable[..., list[str]]


@pytest.fixture
def looks(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Note when the worker looks for accepted jobs, which it opens the catalogue for."""
    times: list[float] = []
    publish: Publish = workflow_delivery.publish

    def noted(*given: Any, **options: Any) -> list[str]:
        times.append(time.monotonic())
        return publish(*given, **options)

    monkeypatch.setattr(workflow_delivery, "publish", noted)
    return times


@pytest.fixture
def core(tmp_path: Path, looks: list[float]) -> Iterator[Any]:
    """Open a new library, and wait until its worker has looked once."""
    with create_core(
        database_path=str(tmp_path / "library.sqlite"),
        db_type="SQLite",
        create=True,
        durable_job_path=str(tmp_path / "jobs.sqlite"),
        enable_maintenance=False,
    ) as runtime:
        _until(lambda: bool(looks))
        yield runtime


def _until(ready: Callable[[], bool]) -> None:
    """Wait for something which happens in another thread."""
    limit = time.monotonic() + 30
    while not ready():
        assert time.monotonic() < limit, "It didn't happen"
        time.sleep(0.02)


def test_nobody_is_held_up_by_an_idle_core(core: Any, looks: list[float]) -> None:
    """It used to look every two seconds, for 0.15 s on PostgreSQL."""
    time.sleep(5)
    assert len(looks) == 1


def test_an_accepted_job_is_found_at_once(core: Any, looks: list[float]) -> None:
    """Whoever accepts one wakes the worker."""
    core.command("storage.recovery.recover-pending", {})
    _until(
        lambda: any(
            job["state"] == "succeeded" for job in core.query("jobs.list", {})["jobs"]
        )
    )
    # The first look may still have been going on, and have found it.
    assert len(looks) <= 2


def test_a_job_which_could_not_be_handed_over_is_tried_again_soon(
    core: Any, looks: list[float], monkeypatch: pytest.MonkeyPatch
) -> None:
    """It is still in the library, and nobody will wake the worker for it again."""
    noted: Publish = workflow_delivery.publish
    failures = iter([True])

    def fail_once(*given: Any, **options: Any) -> list[str]:
        if next(failures, False):
            raise OSError("The disk is full")
        return noted(*given, **options)

    monkeypatch.setattr(workflow_delivery, "publish", fail_once)
    started = time.monotonic()
    core.command("storage.recovery.recover-pending", {})
    _until(lambda: len(looks) == 2)
    assert looks[1] - started < 10
