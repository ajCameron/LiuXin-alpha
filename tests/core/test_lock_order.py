"""See that the watch over the order of locks finds what it is there for."""

import threading

import pytest

from tests.support import core_lock_order as watch


@pytest.fixture
def locks(monkeypatch):
    """Make three watched locks, the first of them Core's."""
    monkeypatch.setattr(watch, "orders", watch.Orders())
    monkeypatch.setattr(watch._held, "locks", [], raising=False)
    monkeypatch.setattr(watch, "who", lambda: "a client")
    names = ("core/runtime.py:1 _command_lock", "one", "two")
    return [watch.WatchedRLock(watch.RLOCK(), name) for name in names]


def test_both_orders_without_core_s_lock_are_noticed(locks):
    _, one, two = locks
    with one, two:
        pass
    assert watch.orders.deadlocks() == []
    with two, one:
        pass
    (told,) = watch.orders.deadlocks()
    assert "one then two: a client" in told and "two then one: a client" in told


def test_one_of_them_with_core_s_lock_does_not_help(locks):
    core, one, two = locks
    with core, one, two:
        pass
    with two, one:
        pass
    assert len(watch.orders.deadlocks()) == 1


def test_any_order_is_fine_with_core_s_lock(locks):
    core, one, two = locks
    with core, one, two:
        pass
    with core, two, one:
        pass
    assert watch.orders.deadlocks() == []


def test_taking_core_s_lock_last_is_noticed(locks):
    core, one, _ = locks
    with core, one:
        pass
    with one, core:
        pass
    assert len(watch.orders.deadlocks()) == 1


def test_waiting_gives_every_hold_back(locks):
    _, one, two = locks
    condition = threading.Condition(one)
    with one, one:
        assert not condition.wait(0.01)
        assert watch._held.locks == [one, one]
    with two:
        assert watch._held.locks == [two]
    assert watch._held.locks == [] and not watch.orders.seen


def test_only_liuxin_s_locks_are_watched():
    made = watch.making(watch.RLOCK, watch.WatchedRLock)
    assert not isinstance(made(), watch.Watched)
    there: dict = {"make": made}
    code = "class Thing:\n def __init__(self):\n  self._lock = make()\nthing = Thing()"
    exec(compile(code, "/somewhere/LiuXin_alpha/core/thing.py", "exec"), there)
    assert isinstance(there["thing"]._lock, watch.WatchedRLock)
