"""Threads which share a catalogue's driver must not corrupt each other's reads.

A Core's durable worker refreshes the owner's Stores through the owner's driver,
while in-process callers may be using ``core.library`` directly.
"""

from __future__ import annotations

import sys
import threading
import time
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from typing import Any

import pytest

SECONDS = 1.5


@pytest.fixture
def eager_switching() -> Iterator[None]:
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-5)
    try:
        yield
    finally:
        sys.setswitchinterval(interval)


def _failures(*actions: Callable[[], None]) -> Counter[str]:
    """Repeat each action in its own thread and count what goes wrong."""
    failures: Counter[str] = Counter()
    start = threading.Barrier(len(actions))
    deadline = time.monotonic() + SECONDS

    def repeat(action: Callable[[], None]) -> None:
        start.wait(10)
        while time.monotonic() < deadline:
            try:
                action()
            except Exception as error:
                failures[repr(error)[:120]] += 1

    threads = [threading.Thread(target=repeat, args=(item,)) for item in actions]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(60)
    assert not any(thread.is_alive() for thread in threads)
    return failures


def test_the_same_query_in_two_threads_returns_its_own_rows(
    db: Any, eager_switching: None
) -> None:
    wrapper = db.driver_wrapper

    def read() -> None:
        row = wrapper.fetch_one("SELECT 7 AS number, 'seven' AS name")
        values = row.values() if isinstance(row, Mapping) else row
        assert tuple(values) == (7, "seven")

    assert not _failures(read, read, read)


def test_schema_reads_survive_a_concurrent_refresh(
    db: Any, eager_switching: None
) -> None:
    driver = db.driver
    expected = list(driver.direct_get_column_headings("works"))

    def read() -> None:
        assert driver.direct_get_column_headings("works") == expected
        assert "works" in driver.direct_get_tables()

    def refresh() -> None:
        driver.direct_get_tables(force_refresh=True)
        time.sleep(0.01)

    def forget() -> None:
        driver.zero_prop_cache()
        driver.call_after_table_changes()
        time.sleep(0.01)

    assert not _failures(read, read, refresh, forget)
