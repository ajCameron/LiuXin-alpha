"""Bound HTTP sockets and retained buffers before creating request threads."""

from __future__ import annotations

import json
import math
import socket
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from io import BufferedIOBase
from typing import Any


class BufferCapacityError(ValueError):
    """The shared transport memory budget has no capacity for this operation."""


class BufferBudget:
    """Reserve raw request/response bytes without waiting behind stalled sockets."""

    def __init__(self, capacity: int = 64 * 1024 * 1024):
        self.capacity = capacity
        self.used = 0
        self._lock = threading.Lock()

    @contextmanager
    def reserve(self, size: int) -> Iterator[None]:
        with self.growing() as reservation:
            reservation.grow(size)
            yield

    @contextmanager
    def growing(self) -> Iterator[_Reservation]:
        """Account a growing workspace without one context object per allocation."""
        reservation = _Reservation(self)
        try:
            yield reservation
        finally:
            with self._lock:
                self.used -= reservation.size
                reservation.closed = True


class _Reservation:
    """One caller's share of a budget; BufferBudget.growing releases it."""

    def __init__(self, budget: BufferBudget) -> None:
        self.budget, self.size, self.closed = budget, 0, False

    def grow(self, size: int) -> None:
        with self.budget._lock:
            if self.closed:
                raise RuntimeError("Reservation is closed")
            if size < 0 or self.budget.used + size > self.budget.capacity:
                raise BufferCapacityError(
                    "Core HTTP buffer budget exhausted; retry later"
                )
            self.budget.used += size
            self.size += size


class DeadlineReader:
    """Give all reads in one protocol phase a single monotonic deadline."""

    def __init__(
        self, reader: BufferedIOBase, connection: socket.socket, seconds: float
    ) -> None:
        self.reader = reader
        self.connection = connection
        self.reset(seconds)

    def reset(self, seconds: float) -> None:
        self.deadline = time.monotonic() + seconds

    def _read(self, method: str, size: int = -1) -> bytes:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("Core HTTP read deadline exceeded")
        self.connection.settimeout(remaining)
        return getattr(self.reader, method)(size)

    def readline(self, size: int = -1) -> bytes:
        # Buffered readline can repeatedly receive a byte just before its socket
        # timeout. Consume through read1 so the total deadline is rechecked.
        data = bytearray()
        while size < 0 or len(data) < size:
            byte = self._read("read1", 1)
            if not byte:
                break
            data.extend(byte)
            if byte == b"\n":
                break
        return bytes(data)

    def read(self, size: int) -> bytes:
        data = bytearray()
        while len(data) < size:
            chunk = self._read("read1", min(size - len(data), 64 * 1024))
            if not chunk:
                raise ValueError("Request body ended before Content-Length")
            data.extend(chunk)
        return bytes(data)

    def close(self) -> None:
        self.reader.close()


def _refused_connection() -> bytes:
    """Answer a connection beyond the socket bound as other refusals are answered."""
    body = json.dumps(
        {
            "ok": False,
            "error_code": "capacity_exhausted",
            "error": "Core HTTP connection capacity exhausted; retry later.",
        }
    ).encode()
    return (
        b"HTTP/1.1 503 Service Unavailable\r\nContent-Type: application/json\r\n"
        b"Content-Length: " + str(len(body)).encode() + b"\r\n"
        b"Connection: close\r\nRetry-After: 1\r\n\r\n" + body
    )


_REFUSED_CONNECTION = _refused_connection()


class BoundedHTTPServer(ThreadingHTTPServer):
    """Bound sockets before parsing and reserve capacity from application handlers.

    By default twelve application handlers share sixteen socket slots. Remaining
    slots can parse new requests and serve controls after authentication; they do
    not bypass the socket cap for clients claiming control authority.
    """

    daemon_threads = True
    block_on_close = False
    request_queue_size = 32

    def __init__(
        self,
        *args: Any,
        max_requests: int = 16,
        control_reserve: int | None = None,
        **kwargs: Any,
    ) -> None:
        if control_reserve is None:
            control_reserve = min(4, max_requests - 1)
        if not 0 <= control_reserve < max_requests:
            raise ValueError(
                "control_reserve must be between zero and max_requests - 1"
            )
        self._max_requests = max_requests
        self._admission = threading.BoundedSemaphore(max_requests)
        self._data_admission = threading.BoundedSemaphore(
            max_requests - control_reserve
        )
        # Job waits may hold at most half the application slots at once.
        self._wait_admission = threading.BoundedSemaphore(
            max(1, (max_requests - control_reserve) // 2)
        )
        self._shutdown_admission = threading.BoundedSemaphore(1)
        self._requests = threading.Condition()
        self._active_requests = 0
        super().__init__(*args, **kwargs)

    def admit_data_request(self) -> bool:
        """Claim application capacity only after authentication and parsing."""
        return self._data_admission.acquire(blocking=False)

    def release_data_request(self) -> None:
        """Release application capacity after response handling finishes."""
        self._data_admission.release()

    def admit_wait_request(self) -> bool:
        """Claim one bounded place to wait; a refused wait is answered at once."""
        return self._wait_admission.acquire(blocking=False)

    def release_wait_request(self) -> None:
        """Release a waiting place after response handling finishes."""
        self._wait_admission.release()

    def admit_shutdown_request(self) -> bool:
        """Allow one waiting shutdown RPC without monopolizing control capacity."""
        return self._shutdown_admission.acquire(blocking=False)

    def release_shutdown_request(self) -> None:
        """Release the shutdown permit after response handling finishes."""
        self._shutdown_admission.release()

    def drain_requests(self, timeout: float = 30.0) -> bool:
        """After listener shutdown, wait at most timeout seconds for handlers.

        False leaves handlers running. Runtime execution accounting, rather than
        this transport wait, must protect resources from premature closure.
        """
        if not math.isfinite(timeout) or timeout < 0:
            raise ValueError("timeout must be finite and nonnegative")
        with self._requests:
            return self._requests.wait_for(lambda: self._active_requests == 0, timeout)

    def _release_request(self) -> None:
        with self._requests:
            self._admission.release()
            self._active_requests -= 1
            self._requests.notify_all()

    def process_request(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: Any
    ) -> None:
        if not isinstance(request, socket.socket):
            raise TypeError("HTTP admission requires a TCP socket")
        if not self._admission.acquire(blocking=False):
            try:
                request.settimeout(0.05)
                request.sendall(_REFUSED_CONNECTION)
                # Closing over unread input resets the connection, which could
                # destroy this answer and leave the caller unsure what happened.
                request.shutdown(socket.SHUT_WR)
                request.recv(65536)
            except OSError:
                pass
            finally:
                self.shutdown_request(request)
            return
        with self._requests:
            self._active_requests += 1
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._release_request()
            raise

    def process_request_thread(
        self, request: socket.socket | tuple[bytes, socket.socket], client_address: Any
    ) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._release_request()
