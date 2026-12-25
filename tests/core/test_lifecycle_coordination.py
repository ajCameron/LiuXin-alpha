"""Regressions for independent controls and truthful shared shutdown outcomes."""

import threading
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace

import pytest

from LiuXin_alpha.core import CoreCommand, CoreQuery
from LiuXin_alpha.core.errors import CoreShutdownError
from LiuXin_alpha.core.lifecycle import Lifecycle


def test_timeout_continues_one_cleanup_and_concurrent_callers_wait():
    lifecycle = Lifecycle()
    entered, release = threading.Event(), threading.Event()
    calls = []

    def cleanup():
        calls.append("cleanup")
        entered.set()
        assert release.wait(5)

    try:
        with pytest.raises(CoreShutdownError) as failure:
            lifecycle.shutdown(cleanup, 0.01)
        assert failure.value.code == "shutdown_timeout"
        assert entered.wait(1)
        assert lifecycle.status()["state"] == "DRAINING"
        with ThreadPoolExecutor(2) as pool:
            first = pool.submit(lifecycle.shutdown, cleanup, 5)
            second = pool.submit(lifecycle.shutdown, cleanup, 5)
            assert not first.done() and not second.done()
            release.set()
            assert first.result() == second.result() == 0
        assert calls == ["cleanup"]
        assert lifecycle.status()["state"] == "CLOSED"
    finally:
        release.set()


def test_cleanup_failure_is_sticky():
    lifecycle = Lifecycle()
    calls = []

    def cleanup():
        calls.append("cleanup")
        raise RuntimeError("broken closer")

    for _attempt in range(2):
        with pytest.raises(CoreShutdownError) as failure:
            lifecycle.shutdown(cleanup, 1)
        assert failure.value.code == "shutdown_failed"
        assert isinstance(failure.value.__cause__, RuntimeError)
    assert calls == ["cleanup"]
    assert lifecycle.status()["state"] == "FAILED"


def test_shutdown_thread_start_failure_is_terminal(monkeypatch):
    lifecycle = Lifecycle()

    def fail_start(thread):
        raise RuntimeError("cannot start thread")

    monkeypatch.setattr(threading.Thread, "start", fail_start)
    for _attempt in range(2):
        with pytest.raises(CoreShutdownError) as failure:
            lifecycle.shutdown(lambda: None, 0)
        assert failure.value.code == "shutdown_failed"
        assert str(failure.value.__cause__) == "cannot start thread"
    assert lifecycle.status()["state"] == "FAILED"


@pytest.mark.parametrize("timeout", [-1, float("nan"), float("inf"), True])
def test_invalid_timeout_does_not_start_shutdown(timeout):
    lifecycle = Lifecycle()
    with pytest.raises(ValueError):
        lifecycle.shutdown(lambda: None, timeout)
    assert lifecycle.state == "RUNNING"


def test_controls_survive_lost_owner_and_full_application_queue(core_runtime_factory):
    runtime = core_runtime_factory()
    checks = []

    def lost():
        checks.append("check")
        raise RuntimeError("lost owner")

    runtime._catalogue_owner = SimpleNamespace(check=lost)
    for _slot in range(32):
        assert runtime._dispatch_slots.acquire(blocking=False)
    try:
        live = runtime.execute_query(CoreQuery("health.live")).result
        assert live["live"] is True
        status = runtime.execute_query(CoreQuery("shutdown.status")).result
        assert status["state"] == "RUNNING"
        assert checks == []
    finally:
        for _slot in range(32):
            runtime._dispatch_slots.release()
        runtime._catalogue_owner = None
        runtime.shutdown()


def test_shutdown_waits_for_concurrent_nonserialized_handler(core_runtime_factory):
    runtime = core_runtime_factory()
    entered, release = threading.Event(), threading.Event()

    def handler(owner, query):
        entered.set()
        assert release.wait(5)
        return 1

    runtime.register_query_handler("test.wait", handler, serialized=False)
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(runtime.execute_query, CoreQuery("test.wait"))
        assert entered.wait(1)
        try:
            with pytest.raises(CoreShutdownError) as failure:
                runtime.shutdown(timeout_seconds=0.01)
            assert failure.value.code == "shutdown_timeout"
            assert runtime.is_shutdown
            assert runtime.execute_query(CoreQuery("health.live")).result["live"]
            with pytest.raises(CoreShutdownError):
                runtime.execute_query(CoreQuery("health"))
        finally:
            release.set()
        assert pending.result().result == 1
    assert runtime.shutdown() == 0
    assert runtime.shutdown_status()["state"] == "CLOSED"


def test_shutdown_rpc_does_not_wait_for_itself(core_runtime_factory):
    runtime = core_runtime_factory()
    response = runtime.execute_command(CoreCommand("shutdown", {"timeout_seconds": 1}))
    assert response.result == 0
    assert (
        runtime.execute_query(CoreQuery("shutdown.status")).result["state"] == "CLOSED"
    )


def test_remote_legacy_result_is_detached_before_drain(
    core_runtime_factory, monkeypatch
):
    import LiuXin_alpha.core.runtime as runtime_module

    runtime = core_runtime_factory()
    entered, release = threading.Event(), threading.Event()
    original = runtime_module.to_wire
    result = {"resource_backed": True}

    def detach(value):
        if value is result:
            entered.set()
            assert release.wait(5)
        return original(value)

    monkeypatch.setattr(runtime_module, "to_wire", detach)
    runtime.register_query_handler(
        "test.legacy",
        lambda owner, query: result,
        transport_stable=False,
        remote_capabilities=("read",),
    )
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(
            runtime.execute_query,
            CoreQuery("test.legacy"),
            capabilities=frozenset({"read"}),
        )
        try:
            assert entered.wait(1)
            with pytest.raises(CoreShutdownError) as failure:
                runtime.shutdown(timeout_seconds=0.01)
            assert failure.value.code == "shutdown_timeout"
        finally:
            release.set()
        assert pending.result().result == result
    runtime.shutdown()


def test_blocked_ownership_probe_does_not_block_liveness(core_runtime_factory):
    runtime = core_runtime_factory()
    entered, release = threading.Event(), threading.Event()

    def blocked():
        entered.set()
        assert release.wait(5)

    runtime._catalogue_owner = SimpleNamespace(check=blocked)
    with ThreadPoolExecutor(1) as pool:
        pending = pool.submit(runtime.execute_query, CoreQuery("health"))
        try:
            assert entered.wait(1)
            assert runtime.execute_query(CoreQuery("health.live")).result["live"]
            assert (
                runtime.execute_query(CoreQuery("shutdown.status")).result["state"]
                == "RUNNING"
            )
        finally:
            release.set()
            pending.result()
            runtime._catalogue_owner = None
            runtime.shutdown()


def test_owner_failure_does_not_bypass_authorization(core_runtime_factory):
    runtime = core_runtime_factory()
    checked = []

    def lost():
        checked.append(True)
        raise RuntimeError("lost")

    runtime._catalogue_owner = SimpleNamespace(check=lost)
    try:
        with pytest.raises(Exception) as failure:
            runtime.execute_command(
                CoreCommand("shutdown"), capabilities=frozenset({"read"})
            )
        assert failure.value.code == "permission_denied"
        assert runtime.shutdown_status()["state"] == "RUNNING"
        assert checked == []
    finally:
        runtime._catalogue_owner = None
        runtime.shutdown()


def test_runtime_close_failure_remains_visible(core_runtime_factory):
    runtime = core_runtime_factory()
    calls = []

    def fail():
        calls.append("close")
        raise RuntimeError("cannot close")

    runtime._plugin_attachments = [SimpleNamespace(close=fail)]
    for _attempt in range(2):
        with pytest.raises(CoreShutdownError) as failure:
            runtime.shutdown()
        assert failure.value.code == "shutdown_failed"
    assert calls == ["close"]
    assert (
        runtime.execute_query(CoreQuery("shutdown.status")).result["state"] == "FAILED"
    )
    runtime._events.close()
