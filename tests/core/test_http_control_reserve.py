"""Control admission remains bounded and independent of application execution."""

import json
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from http.client import HTTPConnection

import pytest

from LiuXin_alpha.core.authorization import CoreTransportPolicy
from LiuXin_alpha.core.lifecycle import CONTROL_OPERATIONS
from LiuXin_alpha.core.transport import encoding, http
from LiuXin_alpha.core.transport.bounds import BoundedHTTPServer


@dataclass
class Result:
    result: dict


class BlockingRuntime:
    def __init__(self):
        self.release = threading.Event()
        self.condition = threading.Condition()
        self.calls = []

    def subscribe(self, callback):
        return lambda: None

    def execute_query(self, envelope, *, capabilities):
        name = envelope.name.strip().lower()
        with self.condition:
            self.calls.append(name)
            self.condition.notify_all()
        if name == "application.block":
            assert self.release.wait(10)
        return Result({"name": name})

    execute_command = execute_query


def request(daemon, path, name=None, *, token="test-control", headers=None):
    connection = HTTPConnection(*daemon.server_address, timeout=3)
    request_headers = {"Authorization": f"Bearer {token}"}
    request_headers.update(headers or {})
    body = None
    if name is not None:
        body = json.dumps({"name": name, "payload": {}})
        request_headers["Content-Type"] = "application/json"
    try:
        connection.request(
            "POST" if body is not None else "GET",
            "/library" + path,
            body=body,
            headers=request_headers,
        )
        response = connection.getresponse()
        return response.status, dict(response.getheaders()), json.loads(response.read())
    finally:
        connection.close()


@pytest.fixture
def saturated_daemon(monkeypatch):
    monkeypatch.setattr(
        http,
        "BoundedHTTPServer",
        partial(BoundedHTTPServer, max_requests=4, control_reserve=2),
    )
    runtime = BlockingRuntime()
    daemon = http.CoreHttpDaemon(
        runtime,
        endpoint_namespace="library",
        policy=CoreTransportPolicy.trusted("test-control"),
    )
    daemon.start()
    server = daemon._server
    with ThreadPoolExecutor(max_workers=2) as executor:
        pending = [
            executor.submit(request, daemon, "/rpc/query", "application.block")
            for _ in range(2)
        ]
        try:
            with runtime.condition:
                assert runtime.condition.wait_for(lambda: len(runtime.calls) == 2, 3)
            yield daemon, runtime
        finally:
            runtime.release.set()
            try:
                for future in pending:
                    assert future.result(timeout=3)[0] == 200
            finally:
                daemon.stop()
                assert server.drain_requests(timeout=3)
                assert daemon._buffers.used == 0


@pytest.mark.parametrize("name", sorted(CONTROL_OPERATIONS))
@pytest.mark.parametrize("route", ["/rpc/query", "/rpc/command"])
@pytest.mark.parametrize("uppercase", [False, True])
def test_controls_dispatch_through_saturated_application_capacity(
    saturated_daemon,
    name,
    route,
    uppercase,
):
    daemon, runtime = saturated_daemon
    spelling = name.upper() if uppercase else name
    status, _, payload = request(daemon, route, " " + spelling + " ")
    assert status == 200
    assert payload["result"]["name"] == name
    assert runtime.calls[-1] == name


@pytest.mark.parametrize(
    "path,name",
    [
        ("/rpc/query", "application.other"),
        ("/rpc/command", "application.other"),
        ("/api/describe", None),
        ("/events/next?timeout=60", None),
    ],
)
def test_application_and_polling_cannot_consume_control_reserve(
    saturated_daemon,
    path,
    name,
):
    daemon, runtime = saturated_daemon
    status, headers, payload = request(daemon, path, name)
    assert status == 503
    assert headers["Retry-After"] == "1"
    assert payload["error_code"] == "capacity_exhausted"
    assert runtime.calls == ["application.block"] * 2
    assert request(daemon, "/health")[0] == 200


@pytest.mark.parametrize(
    "headers,token",
    [
        ({}, "wrong-token"),
        ({"Origin": "https://example.com"}, "test-control"),
        ({"Host": "example.com"}, "test-control"),
    ],
)
def test_control_names_never_bypass_authentication(saturated_daemon, headers, token):
    daemon, runtime = saturated_daemon
    status, _, _ = request(
        daemon,
        "/rpc/command",
        "shutdown",
        token=token,
        headers=headers,
    )
    assert status in {401, 403}
    assert runtime.calls == ["application.block"] * 2
    assert request(daemon, "/health")[0] == 200


def test_drain_timeout_does_not_consume_admission(saturated_daemon):
    daemon, _ = saturated_daemon
    server = daemon._server
    started = time.monotonic()
    assert not server.drain_requests(timeout=0.02)
    assert time.monotonic() - started < 1
    assert not server.drain_requests(timeout=0)
    assert request(daemon, "/health")[0] == 200


def test_socket_cap_still_bounds_unparsed_control_claims(saturated_daemon):
    daemon, _ = saturated_daemon
    sockets = []
    try:
        for _ in range(2):
            connection = socket.create_connection(daemon.server_address, timeout=3)
            sockets.append(connection)
            connection.sendall(b"POST /library/rpc/command?name=shutdown HTTP/1.1\r\n")
        deadline = time.monotonic() + 3
        while daemon._server._admission._value and time.monotonic() < deadline:
            time.sleep(0.01)
        assert daemon._server._admission._value == 0
        with socket.create_connection(daemon.server_address, timeout=3) as excess:
            assert b"503 Service Unavailable" in excess.recv(4096)
    finally:
        for connection in sockets:
            connection.close()


@pytest.mark.parametrize("timeout", [-1, float("inf"), float("nan")])
def test_drain_rejects_unbounded_timeout(timeout):
    with BoundedHTTPServer(("127.0.0.1", 0), http.BaseHTTPRequestHandler) as server:
        with pytest.raises(ValueError, match="finite and nonnegative"):
            server.drain_requests(timeout)
        assert server.drain_requests(0)


def test_thread_start_failure_releases_socket_capacity(monkeypatch):
    def fail(*args):
        raise RuntimeError("thread startup failed")

    with BoundedHTTPServer(("127.0.0.1", 0), http.BaseHTTPRequestHandler) as server:
        monkeypatch.setattr(threading.Thread, "start", fail)
        with socket.socket() as connection:
            with pytest.raises(RuntimeError, match="startup failed"):
                server.process_request(connection, ("127.0.0.1", 1))
        assert server.drain_requests(0)
        assert server._admission._value == 16


@pytest.mark.parametrize("maximum,capacity", [(1, 1), (2, 1), (16, 12)])
def test_default_reserve_preserves_small_server_configurations(maximum, capacity):
    with BoundedHTTPServer(
        ("127.0.0.1", 0),
        http.BaseHTTPRequestHandler,
        max_requests=maximum,
    ) as server:
        for _ in range(capacity):
            assert server.admit_data_request()
        assert not server.admit_data_request()
        for _ in range(capacity):
            server.release_data_request()
        assert server.drain_requests(0)


def test_response_encoding_retains_data_slot_but_not_control_capacity(monkeypatch):
    # One slot more than in use: a client can read a reply before its slot is freed.
    monkeypatch.setattr(
        http,
        "BoundedHTTPServer",
        partial(BoundedHTTPServer, max_requests=3, control_reserve=2),
    )
    entered = threading.Event()
    release = threading.Event()
    original = encoding.encoded_response

    @contextmanager
    def paused_encoding(payload, budget):
        if payload.get("result", {}).get("name") == "application.fast":
            entered.set()
            assert release.wait(10)
        with original(payload, budget) as output:
            yield output

    monkeypatch.setattr(encoding, "encoded_response", paused_encoding)
    runtime = BlockingRuntime()
    with http.CoreHttpDaemon(
        runtime,
        endpoint_namespace="library",
        policy=CoreTransportPolicy.trusted("test-control"),
    ) as daemon:
        server = daemon._server
        with ThreadPoolExecutor(max_workers=1) as executor:
            pending = executor.submit(request, daemon, "/rpc/query", "application.fast")
            try:
                assert entered.wait(3)
                assert request(daemon, "/rpc/query", "application.other")[0] == 503
                assert request(daemon, "/health")[0] == 200
            finally:
                release.set()
            assert pending.result(timeout=3)[0] == 200
        assert server.drain_requests(timeout=3)
        assert request(daemon, "/rpc/query", "application.other")[0] == 200


@pytest.mark.parametrize("shutdown_fails", [False, True])
def test_one_waiting_shutdown_preserves_health_with_twelve_data_requests(
    shutdown_fails,
):
    shutdown_entered = threading.Event()
    shutdown_release = threading.Event()

    class ShutdownRuntime(BlockingRuntime):
        def execute_query(self, envelope, *, capabilities):
            if envelope.name.strip().lower() == "shutdown":
                shutdown_entered.set()
                assert shutdown_release.wait(10)
                if shutdown_fails:
                    raise RuntimeError("shutdown failed")
            return super().execute_query(envelope, capabilities=capabilities)

        execute_command = execute_query

    runtime = ShutdownRuntime()
    with http.CoreHttpDaemon(
        runtime,
        endpoint_namespace="library",
        policy=CoreTransportPolicy.trusted("test-control"),
    ) as daemon:
        server = daemon._server
        with ThreadPoolExecutor(max_workers=13) as executor:
            data_requests = [
                executor.submit(request, daemon, "/rpc/query", "application.block")
                for _ in range(12)
            ]
            try:
                with runtime.condition:
                    assert runtime.condition.wait_for(
                        lambda: len(runtime.calls) == 12, 3
                    )
                assert request(
                    daemon, "/rpc/command", " SHUTDOWN ", token="wrong-token"
                )[0] in {401, 403}
                shutdown_request = executor.submit(
                    request, daemon, "/rpc/command", " SHUTDOWN "
                )
                assert shutdown_entered.wait(3)
                for route in ("/rpc/query", "/rpc/command"):
                    status, headers, payload = request(daemon, route, " shutdown ")
                    assert status == 503
                    assert headers["Retry-After"] == "1"
                    assert payload["error_code"] == "capacity_exhausted"
                    assert "shutdown capacity" in payload["error"]
                assert request(daemon, "/health")[0] == 200
                for name in ("health.ready", "shutdown.status", "owner.info"):
                    assert request(daemon, "/rpc/query", name.upper())[0] == 200
                assert request(daemon, "/rpc/command", " OWNER.SESSION ")[0] == 200
            finally:
                runtime.release.set()
                shutdown_release.set()
            for pending in data_requests:
                assert pending.result(timeout=3)[0] == 200
            assert shutdown_request.result(timeout=3)[0] == (
                400 if shutdown_fails else 200
            )
        assert server.drain_requests(timeout=3)
        shutdown_fails = False
        assert request(daemon, "/rpc/command", "shutdown")[0] == 200
