"""Notice when two threads could end up waiting for each other for ever.

That takes two locks which are taken in both orders, and a thread which does one of these
without having Core's lock. It doesn't take the accident itself: seeing each order once, in
whichever threads and however far apart, is enough to know that it can happen.

The locks have to be watched from when they are made, so this is a plugin, which has to be
loaded before LiuXin is: ``pytest -p tests.support.core_lock_order``. The torture runner does
that.
"""

from __future__ import annotations

import linecache
import sys
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Any

import pytest

from tests.support.core_lock_watch import ALONE, CORE_WORK

LOCK, RLOCK = threading.Lock, threading.RLock
GATE = "_command_lock"  # Core's own, which everybody needs first.
_held = threading.local()


@dataclass
class Orders:
    """Which lock was taken while having which other, and who did it first."""

    # By the two locks, and whether Core's lock was held too.
    seen: dict[tuple[int, int, bool], str] = field(default_factory=dict)
    names: dict[int, str] = field(default_factory=dict)
    made: int = 0

    def taken(self, lock: Watched) -> None:
        """
        Note what this thread had already when it took a lock.

        Example:
            >>> Orders().taken(Watched(RLOCK(), "a"))


        :param lock: The lock, which the thread didn't have before.
        :return: None.
        """
        # Core's lock helps only whoever had it first, not who takes it last.
        gated = any(other.gate for other in _held.locks)
        for other in _held.locks:
            order = (other.number, lock.number, gated)
            if order not in self.seen:
                self.seen[order] = who()

    def deadlocks(self) -> list[str]:
        """
        Find locks which can be taken in a circle, partly without Core's lock.

        Example:
            >>> Orders().deadlocks()
            []


        :return: One explanation for each circle, or nothing if all is well.
        """
        after: dict[int, dict[int, str]] = {}
        for (first, second, _), caller in self.seen.items():
            after.setdefault(first, {}).setdefault(second, caller)
        found = {}
        for (first, second, gated), caller in self.seen.items():
            circle = None if gated or not caller else path(after, second, first)
            if circle:
                steps = zip([first, *circle], circle, strict=False)
                told = [
                    f"{self.names[a]} then {self.names[b]}: {after[a][b] or 'alone'}"
                    for a, b in steps
                ]
                told[0] += f", and without Core's lock: {caller}"
                found.setdefault(frozenset(circle), "\n  ".join(told))
        return list(found.values())


def path(after: dict[int, dict[int, str]], start: int, end: int) -> list[int]:
    """
    Find a way from one lock to another along the orders which were seen.

    Example:
        >>> path({1: {2: ""}, 2: {3: ""}}, 1, 3)
        [1, 2, 3]


    :param after: The locks which were taken while having each one.
    :param start: The first lock.
    :param end: The last one.
    :return: The locks on the way, both ends included, or nothing if there is no way.
    """
    ways, seen = [[start]], {start}
    while ways:
        way = ways.pop()
        if way[-1] == end:
            return way
        for following in after.get(way[-1], {}):
            if following not in seen:
                seen.add(following)
                ways.append([*way, following])
    return []


def who() -> str:
    """
    Name the callers, if they are Core's and others may be using the library too.

    Example:
        >>> who()
        ''


    :return: The thread and its callers, innermost first, or nothing if it can't matter.
    """
    callers: list[str] = []
    core = False
    frame = sys._getframe(2)
    while frame is not None:
        name = frame.f_code.co_filename.replace("\\", "/")
        if name.endswith(CORE_WORK):
            if frame.f_code.co_name in {*ALONE, "create_core"}:
                return ""
            core = True
        if "LiuXin_alpha/" in name:
            place = name.rpartition("LiuXin_alpha/")[2]
            callers.append(f"{place}:{frame.f_lineno} {frame.f_code.co_name}")
        frame = frame.f_back
    if not core:
        return ""
    return f"{threading.current_thread().name}: {' < '.join(callers[:8])}"


class Watched:
    """A lock which tells ``Orders`` when a thread takes it.

    Example:
        >>> with Watched(RLOCK(), "a"):
        ...     pass
    """

    def __init__(self, real: Any, name: str) -> None:
        """
        Wrap a new lock.

        Example:
            >>> lock = Watched(LOCK(), "a")


        :param real: The lock itself.
        :param name: The place in LiuXin which made it.
        :return: None.
        """
        orders.made += 1
        self.real, self.number = real, orders.made
        self.gate = GATE in name
        orders.names[self.number] = name

    def _got(self) -> None:
        """Remember that this thread has the lock, perhaps once more."""
        if not hasattr(_held, "locks"):
            _held.locks = []
        if self not in _held.locks:
            orders.taken(self)
        _held.locks.append(self)

    def _gone(self) -> None:
        """Forget it once. A plain lock may have been taken by another thread."""
        locks = getattr(_held, "locks", [])
        for index in range(len(locks) - 1, -1, -1):
            if locks[index] is self:
                del locks[index]
                return

    def acquire(self, blocking: bool = True, timeout: float = -1) -> bool:
        """Take the lock as ``threading``'s own does."""
        taken: bool = self.real.acquire(blocking, timeout)
        if taken:
            self._got()
        return taken

    def release(self) -> None:
        """Let go of it."""
        self.real.release()
        self._gone()

    def __enter__(self) -> bool:
        """Take it for a block."""
        return self.acquire()

    def __exit__(self, *_: object) -> None:
        """Let go of it after a block."""
        self.release()

    def __getattr__(self, name: str) -> Any:
        """Answer everything else as the lock itself does."""
        return getattr(self.real, name)


class WatchedRLock(Watched):
    """A lock which one thread may take more than once, and a Condition may give back."""

    def _release_save(self) -> Any:
        """Let go of it altogether, to wait for a notification."""
        state = self.real._release_save()
        times = _held.locks.count(self)
        _held.locks = [lock for lock in _held.locks if lock is not self]
        return state, times

    def _acquire_restore(self, state: Any) -> None:
        """Take it again after that, as many times as before."""
        self.real._acquire_restore(state[0])
        for _ in range(state[1]):
            self._got()


def made_by() -> str:
    """
    Say which line of LiuXin is making a lock.

    Example:
        >>> made_by()
        ''


    :return: The file and line, or nothing if it isn't LiuXin's.
    """
    frame = sys._getframe(2)
    if frame.f_code.co_filename == threading.__file__:
        # A Condition makes its own. What an Event waits with doesn't matter.
        frame = frame.f_back
    if frame is not None and frame.f_code.co_filename == "<string>":
        frame = frame.f_back  # A dataclass.
    name = "" if frame is None else frame.f_code.co_filename.replace("\\", "/")
    if frame is None or "/LiuXin_alpha/" not in name:
        return ""
    line = linecache.getline(frame.f_code.co_filename, frame.f_lineno)
    called = line.partition("=")[0].partition(":")[0].strip().removeprefix("self.")
    return f"{name.rpartition('/LiuXin_alpha/')[2]}:{frame.f_lineno} {called}"


def making(real: Callable[[], Any], kind: type[Watched]) -> Callable[[], Any]:
    """
    Replace one of ``threading``'s factories.

    Example:
        >>> isinstance(making(LOCK, Watched)(), Watched)
        False


    :param real: The factory.
    :param kind: What LiuXin gets instead. Everybody else gets what they always do.
    :return: The new factory.
    """

    def make() -> Any:
        """Make a lock, watched if LiuXin asks."""
        name = made_by()
        return kind(real(), name) if name else real()

    return make


@contextmanager
def watching_order() -> Iterator[None]:
    """
    Fail if a deadlock became possible, when the plugin is loaded.

    Example:
        >>> with watching_order():
        ...     pass


    :return: Context for a test.
    """
    watched = orders
    watched.seen.clear()
    yield
    found = watched.deadlocks()
    assert not found, "Two threads could wait for each other:\n" + "\n".join(found)


orders = Orders()


@pytest.hookimpl(tryfirst=True)
def pytest_load_initial_conftests() -> None:
    """Watch the locks which are made from now on, before any conftest loads LiuXin."""
    assert "LiuXin_alpha.core.runtime" not in sys.modules, "This has to come first"
    threading.Lock = making(LOCK, Watched)  # type: ignore[assignment]
    threading.RLock = making(RLOCK, WatchedRLock)  # type: ignore[assignment]


__all__ = ["Orders", "Watched", "orders", "watching_order"]
