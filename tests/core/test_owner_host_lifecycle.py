"""Focused owner lease recovery and host lifecycle regressions."""

import io
import json
import threading
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

from LiuXin_alpha.core import owner_host
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreShutdownError
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.core.queries import CoreQuery


def attachment(**changes):
    return {
        "action": "attach",
        "lease": "a" * 32,
        "instance": "owner",
        "fingerprint": "options",
        "protocol": 1,
        **changes,
    }


def test_idle_closure_excludes_concurrent_attach():
    entered, release = threading.Event(), threading.Event()
    gate = [False]

    def clock():
        if gate[0]:
            entered.set()
            assert release.wait(2)
        return 1.0

    sessions = owner_host.OwnerSessions("owner", "options", idle_seconds=0, clock=clock)
    gate[0] = True
    stopped, errors = [], []
    stopper = threading.Thread(
        target=lambda: stopped.append(sessions.should_stop(busy=False))
    )

    def attach():
        try:
            sessions.session(attachment())
        except ValueError as error:
            errors.append(error)

    attacher = threading.Thread(target=attach)
    stopper.start()
    try:
        assert entered.wait(2)
        attacher.start()
    finally:
        release.set()
        stopper.join(2)
        if attacher.ident is not None:
            attacher.join(2)
    assert not stopper.is_alive() and not attacher.is_alive()
    assert stopped == [True]
    assert len(errors) == 1
    assert sessions.info()["state"] == "DRAINING"
    assert not sessions.leases


def test_attach_wins_idle_admission_and_expired_capacity_is_reclaimed():
    sessions = owner_host.OwnerSessions(
        "owner", "options", idle_seconds=0, clock=lambda: 50
    )
    sessions.leases = {str(index): 49 for index in range(1024)}
    sessions.session(attachment())
    assert not sessions.should_stop(busy=False)
    assert sessions.leases == {"a" * 32: 80}


@pytest.mark.parametrize("lifecycle", ["DRAINING", "FAILED", "CLOSED"])
def test_runtime_lifecycle_rejects_leases_but_keeps_info(lifecycle):
    sessions = owner_host.OwnerSessions(
        "owner", "options", shutdown_status=lambda: {"state": lifecycle}
    )
    assert sessions.info()["state"] == lifecycle
    for action in ("attach", "heartbeat"):
        with pytest.raises(ValueError, match="stopping"):
            sessions.session(attachment(action=action))


class LimitedStop:
    def __init__(self, attempts):
        self.attempts = attempts
        self.waits = []
        self.stopped = False

    def wait(self, delay):
        self.waits.append(delay)
        return self.stopped or len(self.waits) > self.attempts

    def is_set(self):
        return self.stopped

    def set(self):
        self.stopped = True


def renewing_client(attempts):
    client = object.__new__(owner_host.LeasedCoreClient)
    client._lease_stop = LimitedStop(attempts)
    client._lease_lock = threading.Lock()
    client._closed = False
    client._lease_id = "a" * 32
    client._owner_instance = "owner"
    client._owner_fingerprint = "options"
    client._lease_error = None
    client._lease_client = Mock()
    client._lease_thread = Mock()
    client._url = Mock(return_value="http://owner.invalid/rpc")
    client._http_json = Mock(return_value={"ok": True, "result": "response"})
    info = owner_host.OwnerSessions("owner", "options").info()
    client._lease_client.query.return_value = info
    client._lease_client.command.return_value = info
    return client, info


def test_expired_heartbeat_recovers_only_verified_lease_without_application_replay():
    client, info = renewing_client(3)
    client._lease_client.command.side_effect = [RemoteProxyError("expired"), info, info]
    client._renew()
    assert client._lease_client.method_calls == [
        call.command("owner.session", attachment(action="heartbeat")),
        call.query("owner.info"),
        call.command("owner.session", attachment()),
        call.command("owner.session", attachment(action="heartbeat")),
    ]
    assert client._lease_stop.waits == [10, 1, 10, 10]
    assert client._lease_error is None


def test_recovery_backoff_is_bounded_and_unverified_owner_never_attached():
    client, _ = renewing_client(7)
    client._lease_client.command.side_effect = RemoteProxyError("offline")
    client._lease_client.query.side_effect = OSError("offline")
    client._renew()
    assert client._lease_stop.waits == [10, 1, 2, 4, 8, 10, 10, 10]
    client._lease_client.command.assert_called_once_with(
        "owner.session", attachment(action="heartbeat")
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"instance": "replacement"},
        {"fingerprint": "changed"},
        {"protocol": 2},
        {"state": "DRAINING"},
        {"state": "FAILED"},
        {"state": "CLOSED"},
    ],
)
def test_recovery_stops_on_changed_or_stopping_owner(changes):
    client, info = renewing_client(5)
    client._lease_client.command.side_effect = RemoteProxyError("lost heartbeat")
    client._lease_client.query.return_value = {**info, **changes}
    client._renew()
    assert client._lease_stop.is_set()
    assert isinstance(client._lease_error, RuntimeError)
    assert client._lease_client.command.call_count == 1
    assert client._lease_client.query.call_count == 1


def test_recovery_revalidates_attach_response():
    client, info = renewing_client(5)
    client._lease_client.command.side_effect = [
        RemoteProxyError("expired"),
        {**info, "state": "DRAINING"},
    ]
    client._renew()
    assert client._lease_stop.is_set()
    assert client._lease_client.command.call_count == 2


def test_close_during_verification_does_not_reattach():
    client, info = renewing_client(5)
    client._lease_client.command.side_effect = RemoteProxyError("expired")

    def verify(name):
        client._lease_stop.set()
        return info

    client._lease_client.query.side_effect = verify
    client._renew()
    assert client._lease_client.command.call_count == 1


@pytest.mark.parametrize("status_code", [401, 403])
@pytest.mark.parametrize("phase", ["heartbeat", "verification", "reattach"])
def test_auth_failure_stops_renewal_and_fences_application_calls(status_code, phase):
    client, _ = renewing_client(5)
    denied = RemoteProxyError("Access denied", status_code=status_code)
    if phase == "heartbeat":
        client._lease_client.command.side_effect = denied
    elif phase == "verification":
        client._lease_client.command.side_effect = RemoteProxyError("expired")
        client._lease_client.query.side_effect = denied
    else:
        client._lease_client.command.side_effect = [RemoteProxyError("expired"), denied]
    client._renew()
    assert client._lease_error is denied
    assert client._lease_stop.is_set()
    assert len(client._lease_stop.waits) == (1 if phase == "heartbeat" else 2)
    with pytest.raises(RemoteProxyError) as caught:
        client.command("metadata.create", {"title": "Never sent"})
    assert caught.value.code == "session_failed"
    assert caught.value.__cause__ is denied
    client._http_json.assert_not_called()


@pytest.mark.parametrize(
    "operation", ["execute_command", "execute_query", "command", "query"]
)
def test_terminal_owner_change_fences_all_application_entrypoints(operation):
    client, info = renewing_client(5)
    client._lease_client.command.return_value = {**info, "instance": "replacement"}
    client._renew()
    argument = {
        "execute_command": CoreCommand("metadata.create"),
        "execute_query": CoreQuery("metadata.search"),
        "command": "metadata.create",
        "query": "metadata.search",
    }[operation]
    with pytest.raises(RemoteProxyError) as caught:
        getattr(client, operation)(argument)
    assert caught.value.code == "session_failed"
    assert caught.value.__cause__ is client._lease_error
    client._http_json.assert_not_called()


@pytest.mark.parametrize("closed", [False, True])
@pytest.mark.parametrize("name", sorted(owner_host.CONTROL_OPERATIONS))
@pytest.mark.parametrize("operation", ["command", "query"])
def test_lifecycle_controls_remain_available_after_failure_or_close(
    closed, name, operation
):
    client, _ = renewing_client(0)
    client._fail_lease(RuntimeError("Owner changed"))
    if closed:
        client.close()
    assert getattr(client, operation)(name) == "response"
    client._http_json.assert_called_once()
    assert client._lease_stop.is_set()
    assert client._lease_error is not None


@pytest.mark.parametrize("status_code", [401, 403])
@pytest.mark.parametrize("operation", ["command", "query"])
def test_application_auth_failure_is_not_replayed_and_fences_later_calls(
    status_code, operation
):
    client, _ = renewing_client(0)
    denied = RemoteProxyError("Access denied", status_code=status_code)
    client._http_json.side_effect = denied
    with pytest.raises(RemoteProxyError) as caught:
        getattr(client, operation)("metadata.search")
    assert caught.value is denied
    with pytest.raises(RemoteProxyError) as caught:
        getattr(client, operation)("metadata.search")
    assert caught.value.code == "session_failed"
    client._http_json.assert_called_once()


@pytest.mark.parametrize("failed", [False, True])
def test_close_detaches_once_even_after_failure_and_rejects_application_calls(failed):
    client, _ = renewing_client(0)
    original_error = RuntimeError("Owner changed") if failed else None
    if failed:
        client._fail_lease(original_error)
    client._lease_client.command.side_effect = RemoteProxyError("Detach unavailable")
    client.close()
    client.close()
    assert client._lease_error is original_error
    assert client._lease_stop.is_set()
    client._lease_thread.join.assert_called_once_with(timeout=3)
    client._lease_client.command.assert_called_once_with(
        "owner.session",
        {"action": "detach", "lease": "a" * 32, "instance": "owner"},
    )
    for operation in ("command", "query"):
        with pytest.raises(RemoteProxyError) as caught:
            getattr(client, operation)("metadata.search")
        assert caught.value.code == "session_closed"
    client._http_json.assert_not_called()


def test_close_allows_already_admitted_application_request_to_finish():
    client, _ = renewing_client(0)

    def respond(**kwargs):
        client.close()
        return {"ok": True, "result": "completed"}

    client._http_json.side_effect = respond
    assert client.command("metadata.create") == "completed"
    with pytest.raises(RemoteProxyError) as caught:
        client.command("metadata.create")
    assert caught.value.code == "session_closed"
    client._http_json.assert_called_once()


def test_owner_controls_work_under_command_lock_and_during_shutdown(
    core_runtime_factory,
):
    runtime = core_runtime_factory()
    sessions = owner_host.OwnerSessions(
        "owner", "options", shutdown_status=runtime.shutdown_status
    )
    runtime.register_query_handler(
        "owner.info", lambda runtime, query: sessions.info(), serialized=False
    )
    runtime.register_command_handler(
        "owner.session",
        lambda runtime, command: sessions.session(command.payload),
        serialized=False,
    )
    results, errors = [], []

    def control_requests():
        try:
            results.append(runtime.command("owner.session", attachment()))
            results.append(runtime.query("owner.info"))
            with pytest.raises(CoreShutdownError) as caught:
                runtime.shutdown(timeout_seconds=0)
            assert caught.value.code == "shutdown_timeout"
            results.append(runtime.query("owner.info"))
            results.append(runtime.query("shutdown.status"))
        except BaseException as error:
            errors.append(error)

    worker = threading.Thread(target=control_requests, daemon=True)
    try:
        with runtime._command_lock:
            worker.start()
            worker.join(3)
            assert not worker.is_alive(), "Owner controls waited for the command lock"
        assert not errors
        assert [result["state"] for result in results] == [
            "RUNNING",
            "RUNNING",
            "DRAINING",
            "DRAINING",
        ]
    finally:
        runtime.shutdown(timeout_seconds=3)
        worker.join(3)
    assert runtime.shutdown_status()["state"] == "CLOSED"
    assert runtime.query("owner.info")["state"] == "CLOSED"


@pytest.mark.parametrize("initial_state", ["RUNNING", "DRAINING", "FAILED"])
def test_host_keeps_listener_and_record_until_closed(
    tmp_path, monkeypatch, initial_state
):
    from LiuXin_alpha.core import factory
    from LiuXin_alpha.core.transport import http

    path = tmp_path / "owner.json"
    lifecycle = {"state": initial_state}
    runtime = Mock()
    runtime.is_shutdown = initial_state != "RUNNING"
    runtime.shutdown_status.side_effect = lambda: dict(lifecycle)
    daemon = Mock()
    daemon.base_url = "http://127.0.0.1:1234"
    handlers = {}

    def register(name, handler, **options):
        assert options["serialized"] is False
        handlers[name] = handler

    runtime.register_query_handler.side_effect = register
    runtime.register_command_handler.side_effect = register

    def shutdown(timeout_seconds):
        if lifecycle["state"] == "CLOSED":
            return 0
        assert timeout_seconds == 0
        lifecycle["state"] = "DRAINING"
        raise CoreShutdownError("still draining", code="shutdown_timeout")

    runtime.shutdown.side_effect = shutdown
    ticks = []

    def tick(seconds):
        assert seconds == 0.25
        assert path.exists()
        daemon.stop.assert_not_called()
        daemon._server.drain_requests.assert_not_called()
        info = handlers["owner.info"](runtime, None)
        assert info["state"] == lifecycle["state"]
        with pytest.raises(ValueError, match="stopping"):
            handlers["owner.session"](runtime, SimpleNamespace(payload=attachment()))
        ticks.append(lifecycle["state"])
        lifecycle["state"] = "FAILED" if len(ticks) == 1 else "CLOSED"

    sessions_type = owner_host.OwnerSessions
    monkeypatch.setattr(
        owner_host,
        "OwnerSessions",
        lambda *args, **kwargs: sessions_type(*args, idle_seconds=0, **kwargs),
    )
    monkeypatch.setattr(owner_host, "_busy", lambda runtime: False)
    monkeypatch.setattr(owner_host.time, "sleep", tick)
    monkeypatch.setattr(
        owner_host.sys,
        "stdin",
        io.StringIO(
            json.dumps(
                {
                    "options": {},
                    "discovery": str(path),
                }
            )
        ),
    )
    monkeypatch.setattr(factory, "create_core", lambda **options: runtime)
    monkeypatch.setattr(http, "CoreHttpDaemon", lambda *args, **kwargs: daemon)
    assert owner_host.main() == 0
    assert len(ticks) == 2
    assert not path.exists()
    daemon.stop.assert_called_once()
    daemon._server.drain_requests.assert_called_once()
    assert not runtime._command_lock.mock_calls
