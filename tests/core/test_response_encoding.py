"""Response encoding remains bounded while many clients overlap."""

import datetime
import decimal
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

import pytest

from LiuXin_alpha.core.transport.bounds import BufferBudget
from LiuXin_alpha.core.transport.encoding import encoded_response
from LiuXin_alpha.core.wire import CoreWireError, to_wire


@pytest.mark.parametrize(
    "value",
    [
        {"emoji": '雪😀\\"\n' * 2000, "bytes": b"abc\x00" * 2500},
        {
            "date": datetime.date(2026, 12, 24),
            "decimal": decimal.Decimal("1.25"),
            "path": Path("a/b"),
            "uuid": UUID(int=1),
            "set": {3, 1, 2},
        },
        [None, True, False, 1, -1, 1.25, (), {}],
    ],
)
def test_matches_existing_wire_format(value):
    budget = BufferBudget()
    with encoded_response(value, budget) as (stream, length):
        data = stream.read()
        assert len(data) == length
        assert json.loads(data) == to_wire(value)
    assert budget.used == 0
    assert stream.closed


def test_twelve_overlapping_responses_fit_default_budget():
    budget = BufferBudget()
    ready = threading.Barrier(12)

    def respond(_):
        with encoded_response(
            {"ok": False, "error_code": "permission_denied"}, budget
        ) as (stream, _):
            ready.wait(timeout=5)
            assert json.load(stream)["error_code"] == "permission_denied"

    with ThreadPoolExecutor(max_workers=12) as pool:
        list(pool.map(respond, range(12)))
    assert budget.used == 0


@pytest.mark.parametrize(
    "value,limits,match",
    [
        ("雪" * 100, {"max_bytes": 300}, "byte budget"),
        ([1, 2, 3], {"max_values": 3}, "structural"),
        ([[[1]]], {"max_depth": 2}, "structural"),
        ({1: "a", "1": "b"}, {}, "colliding"),
        (float("nan"), {}, "non-finite"),
        (object(), {}, "transport-safe"),
    ],
)
def test_invalid_responses_release_every_reservation(value, limits, match):
    budget = BufferBudget()
    with pytest.raises(CoreWireError, match=match):
        with encoded_response(value, budget, **limits):
            pytest.fail("must validate before exposing output")
    assert budget.used == 0


def test_cycles_capacity_and_disconnect_release_resources():
    @dataclass
    class Node:
        next: object = None

    node = Node()
    node.next = node
    budget = BufferBudget()
    with pytest.raises(CoreWireError, match="cycle"):
        with encoded_response(node, budget):
            pass
    assert budget.used == 0
    with pytest.raises(ValueError, match="exhausted"):
        with encoded_response({}, BufferBudget(10)):
            pass
    with pytest.raises(ConnectionResetError):
        with encoded_response({"a": 1}, budget) as (stream, _):
            raise ConnectionResetError()
    assert budget.used == 0
    assert stream.closed


def test_http_capacity_errors_are_structured_and_release_budget():
    import urllib.error
    import urllib.request
    from unittest.mock import Mock

    from LiuXin_alpha.core.transport.http import CoreHttpDaemon

    runtime = Mock()
    runtime.subscribe.return_value = lambda: None
    runtime.execute_query.return_value.result = {"ok": True}
    daemon = CoreHttpDaemon(runtime)
    daemon.start()
    try:
        with daemon._buffers.reserve(daemon._buffers.capacity):
            with pytest.raises(urllib.error.HTTPError) as failure:
                urllib.request.urlopen(daemon.health_url, timeout=5)
            assert failure.value.code == 503
            assert failure.value.headers["Retry-After"] == "1"
            assert (
                json.loads(failure.value.read())["error_code"] == "capacity_exhausted"
            )
        with urllib.request.urlopen(daemon.health_url, timeout=5) as response:
            assert response.status == 200
        runtime.execute_query.return_value.result = {"value": "雪" * (2 * 1024 * 1024)}
        with pytest.raises(urllib.error.HTTPError) as failure:
            urllib.request.urlopen(daemon.health_url, timeout=5)
        assert failure.value.code == 500
        assert json.loads(failure.value.read())["error_code"] == "response_limit"
        server = daemon._server
        daemon.stop()
        server.drain_requests()
        assert daemon._buffers.used == 0
    finally:
        daemon.stop()


def test_oversized_command_result_still_identifies_its_command():
    """The write may have committed, so the client needs an ID to resolve it."""
    import urllib.error
    import urllib.request
    from unittest.mock import Mock

    from LiuXin_alpha.core.authorization import CoreTransportPolicy
    from LiuXin_alpha.core.commands import CoreCommandResult
    from LiuXin_alpha.core.transport.http import CoreHttpDaemon

    runtime = Mock()
    runtime.subscribe.return_value = lambda: None
    runtime.execute_command.side_effect = lambda command, **_: CoreCommandResult(
        ok=True, command_id=command.command_id, result="雪" * (2 * 1024 * 1024)
    )
    daemon = CoreHttpDaemon(runtime, policy=CoreTransportPolicy.trusted("token"))
    daemon.start()
    try:
        request = urllib.request.Request(
            daemon.base_url + "/rpc/command",
            data=json.dumps({"name": "example", "command_id": "write-1"}).encode(),
            headers={
                "Authorization": "Bearer token",
                "Content-Type": "application/json",
            },
        )
        with pytest.raises(urllib.error.HTTPError) as failure:
            urllib.request.urlopen(request, timeout=10)
        reply = json.loads(failure.value.read())
        assert reply["error_code"] == "response_limit"
        assert reply["command_id"] == "write-1"
    finally:
        daemon.stop()


@pytest.mark.parametrize(
    "value", [datetime.date(2026, 12, 24), decimal.Decimal("1.25"), b"abc"]
)
def test_tagged_scalars_keep_original_structural_limits(value):
    with encoded_response(value, BufferBudget(), max_values=1, max_depth=0) as (
        stream,
        _,
    ):
        assert json.load(stream) == to_wire(value, max_values=1, max_depth=0)
