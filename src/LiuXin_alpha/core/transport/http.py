"""
Host a borrowed Core runtime through threaded HTTP JSON routes and bounded in-memory event history.

Provides health, API descriptions, named command/query envelopes, and one-event
long polling. Namespace prefixes only route URLs. Explicit server policy controls
endpoint authority, bearer authentication, Host checks and browser-origin refusal.
This adapter does not terminate TLS.
Requests have bounded admission, buffers and total read deadlines. Event history
is bounded and reports cursor gaps; it is not a durable delivery service.
"""

from __future__ import annotations

import dataclasses
import ipaddress
import json
import math
import secrets
import threading
import time
import urllib.parse
import uuid
from collections.abc import Callable
from contextlib import ExitStack
from copy import deepcopy
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.authorization import CoreAuthorizationError, CoreTransportPolicy
from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import core_error_details
from LiuXin_alpha.core.events import CoreEvent
from LiuXin_alpha.core.job_waits import REMOTE_WAIT_S, bounded_payload, is_wait
from LiuXin_alpha.core.lifecycle import CONTROL_OPERATIONS
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.core.runtime import CoreRuntime
from LiuXin_alpha.core.transport.bounds import (
    BoundedHTTPServer,
    BufferBudget,
    DeadlineReader,
)
from LiuXin_alpha.core.wire import to_wire

if TYPE_CHECKING:
    from types import TracebackType


class CoreHttpDaemon:
    """
    Manage a threaded HTTP listener and event subscription for one existing runtime.

    Construction stores configuration without binding a socket. Start/stop control
    the transport, not runtime shutdown. Retains up to 1,000 recent events with
    instance-local sequence numbers; each listener restart creates a new stream.
    Lifecycle methods are not serialized against concurrent starts/stops.

    Example:
        >>> from unittest.mock import Mock
        >>> daemon = CoreHttpDaemon(Mock(), endpoint_namespace="/library/")
        >>> daemon.base_path, daemon.is_running
        ('/library', False)
    """

    def __init__(
        self,
        runtime: CoreRuntime,
        *,
        host: str = "127.0.0.1",
        port: int = 0,
        endpoint_namespace: str | None = None,
        max_request_bytes: int = 4 * 1024 * 1024,
        policy: CoreTransportPolicy | None = None,
    ) -> None:
        """
        Borrow a runtime, normalize listener settings, and initialize empty event/lifecycle state.

        Host/port are not bound or availability-checked. Only the integer-converted
        body limit is range-validated here. The default limit is four MiB. The listener
        additionally bounds concurrency, raw buffers and total read deadlines.

        Example:
            >>> from unittest.mock import Mock
            >>> CoreHttpDaemon(Mock(), max_request_bytes=1024).max_request_bytes
            1024


        :param runtime: Existing runtime providing envelope execution and event subscription.
        :param host: Bind-host text, defaulting to loopback and stringified without address validation.
        :param port: Integer-coerced bind port; zero requests an OS-selected ephemeral port at start.
        :param endpoint_namespace: Optional URL prefix normalized by stripping whitespace and outer slashes.
        :param max_request_bytes: Positive integer limit on declared Content-Length before reading a JSON body.
        :param policy: Server-owned authority and credentials; omitted means loopback read-only access.
        :return: ``None`` after storing configuration and initializing the condition/event buffer.
        :raises ValueError: If the converted request limit is below one or an integer conversion fails.
        """
        self.runtime = runtime
        self.host = str(host)
        self.port = int(port)
        self.endpoint_namespace = self._normalize_namespace(endpoint_namespace)
        self.max_request_bytes = int(max_request_bytes)
        if self.max_request_bytes < 1:
            raise ValueError("max_request_bytes must be >= 1.")
        self._buffers = BufferBudget()
        self.policy = policy or CoreTransportPolicy()
        try:
            loopback = ipaddress.ip_address(self.host).is_loopback
        except ValueError:
            loopback = self.host.lower() == "localhost"
        if not loopback and self.policy.bearer_token is None:
            raise ValueError("Non-loopback Core HTTP requires a bearer token.")

        self._server: ThreadingHTTPServer | None = None
        self._thread: threading.Thread | None = None
        self._unsubscribe: Callable[[], None] | None = None

        self._event_lock = threading.Condition()
        self._event_stream = str(uuid.uuid4())
        self._event_sequence = 0
        self._events: list[tuple[int, dict[str, Any]]] = []
        self._event_bytes = 0
        self._event_sizes: list[int] = []
        self._running = False
        self._lifecycle_lock = threading.RLock()

    @staticmethod
    def _normalize_namespace(namespace: str | None) -> str:
        """
        Strip outer whitespace and slashes from an optional namespace without escaping or validating interior text.

        Example:
            >>> CoreHttpDaemon._normalize_namespace(" /libraries/demo/ ")
            'libraries/demo'


        :param namespace: Optional URL prefix; falsey values become empty text before normalization.
        :return: Prefix text without outer slashes, or empty text for an unnamespaced listener.
        """
        token = str(namespace or "").strip().strip("/")
        return token

    def validate_request_body_length(self, content_length: int) -> int:
        """
        Integer-convert a declared body length and require it to be positive and within the configured limit.

        This validates the declaration, not actual bytes received or reading time.

        Example:
            >>> from unittest.mock import Mock
            >>> CoreHttpDaemon(Mock(), max_request_bytes=10).validate_request_body_length(10)
            10


        :param content_length: Declared request-body byte count, coerced to an integer.
        :return: Validated positive length, inclusive of the configured maximum.
        :raises ValueError: For an empty/negative/oversized declaration or invalid integer conversion.
        """

        length = int(content_length)
        if length <= 0:
            raise ValueError("Request body cannot be empty.")
        if length > self.max_request_bytes:
            raise ValueError(
                f"Request body exceeds the configured {self.max_request_bytes} byte limit."
            )
        return length

    @property
    def is_running(self) -> bool:
        """
        Return the lifecycle flag without probing listener or worker-thread health.

        Example:
            >>> from unittest.mock import Mock
            >>> CoreHttpDaemon(Mock()).is_running
            False


        :return: Boolean running flag set only after listener startup and event subscription succeed.
        """
        return bool(self._running)

    @property
    def server_address(self) -> tuple[str, int]:
        """
        Return the stored server's bound host and port, including an assigned ephemeral port.

        Example:
            >>> address = daemon.server_address  # doctest: +SKIP


        :return: Host text and integer port from the current server object, without a connectivity probe.
        :raises RuntimeError: If no server object is retained, including after stop.
        """
        if self._server is None:
            raise RuntimeError("Daemon has not started yet.")
        host, port = self._server.server_address[:2]
        return str(host), int(port)

    @property
    def base_path(self) -> str:
        """
        Prefix the stored namespace with one slash, using empty text for an unnamespaced endpoint.

        Example:
            >>> from unittest.mock import Mock
            >>> CoreHttpDaemon(Mock(), endpoint_namespace="books").base_path
            '/books'


        :return: Literal namespace routing prefix; interior characters are not URL-escaped.
        """
        if not self.endpoint_namespace:
            return ""
        return "/" + self.endpoint_namespace

    @property
    def base_url(self) -> str:
        """
        Format an HTTP URL from the bound listener address and literal namespace prefix.

        This advertises the bind address, not a separately configured public origin
        or guaranteed reachable client address.

        Example:
            >>> url = daemon.base_url  # doctest: +SKIP


        :return: Plain HTTP base URL for the retained server address.
        :raises RuntimeError: If the server has not started or has been cleared by stop.
        """
        host, port = self.server_address
        return f"http://{host}:{port}{self.base_path}"

    @property
    def health_url(self) -> str:
        """
        Append the GET health route to the current bound base URL.

        Example:
            >>> url = daemon.health_url  # doctest: +SKIP


        :return: Health URL; computing it requires a retained server object.
        """
        return self.base_url + "/health"

    @property
    def describe_url(self) -> str:
        """
        Append the GET API-description route to the current bound base URL.

        Example:
            >>> url = daemon.describe_url  # doctest: +SKIP


        :return: Introspection URL before optional query-string filters are added.
        """
        return self.base_url + "/api/describe"

    @property
    def query_url(self) -> str:
        """
        Append the POST query-envelope route to the bound base URL.

        Example:
            >>> url = daemon.query_url  # doctest: +SKIP


        :return: Named query RPC URL, requiring a retained server address.
        """
        return self.base_url + "/rpc/query"

    @property
    def command_url(self) -> str:
        """
        Append the POST command-envelope route to the bound base URL.

        Example:
            >>> url = daemon.command_url  # doctest: +SKIP


        :return: Named command RPC URL, without validating any particular command route.
        """
        return self.base_url + "/rpc/command"

    @property
    def events_next_url(self) -> str:
        """
        Append the GET one-event polling route to the bound base URL.

        Example:
            >>> url = daemon.events_next_url  # doctest: +SKIP


        :return: Polling URL before after/timeout query parameters are appended.
        """
        return self.base_url + "/events/next"

    def start(self) -> None:
        """Start once under lifecycle exclusion; unwind every partially acquired resource."""
        with self._lifecycle_lock:
            self._start_locked()

    def _start_locked(self) -> None:
        """
        Bind a threaded listener, launch its serving thread, and subscribe to runtime events.

        An already-running flag makes this a no-op. The handler class captures
        this daemon and exposes only the configured routes. The server/thread are
        installed only after subscription and thread startup succeed. Failures
        release the listener and subscription. Each request checks configured authority.

        Example:
            >>> daemon.start()  # doctest: +SKIP


        :return: ``None`` after successful startup, or immediately when already marked running.
        """
        if self._running:
            return

        daemon = self

        class _Handler(BaseHTTPRequestHandler):
            def setup(self) -> None:
                self._request_buffers = ExitStack()
                super().setup()
                self.rfile = DeadlineReader(self.rfile, self.connection, 10.0)

            """
            Serve this daemon's HTTP/1.1 routes with JSON responses and suppressed request logging.

            The class is created per start call and closes over its owning daemon.
            Request execution uses the borrowed runtime's own synchronization.

            Example:
                >>> handler = _Handler(request, address, server)  # doctest: +SKIP
            """

            server_version = "LiuXinCoreHTTP/0.1"
            protocol_version = "HTTP/1.1"

            def finish(self) -> None:
                try:
                    super().finish()
                finally:
                    self._request_buffers.close()

            def log_message(self, format: str, *args: object) -> None:
                """
                Suppress standard handler log output without interpolating the supplied message.

                Example:
                    >>> handler.log_message("request %s", "ignored")  # doctest: +SKIP


                :param format: Ignored standard-library log format string.
                :param args: Ignored values normally interpolated into that log message.
                :return: ``None`` without writing a transport log entry.
                """
                # Keep transport tests deterministic and quiet.
                del format, args
                return

            def _admit_operation(self, name: str) -> bool:
                """Keep reserved sockets available to authenticated control operations."""
                name = name.strip().lower()
                if name == "shutdown":
                    if self.server.admit_shutdown_request():
                        self._request_buffers.callback(
                            self.server.release_shutdown_request
                        )
                        return True
                    capacity = "shutdown"
                elif name in CONTROL_OPERATIONS:
                    return True
                elif self.server.admit_data_request():
                    self._request_buffers.callback(self.server.release_data_request)
                    return True
                else:
                    capacity = "application"
                self._send_json(
                    HTTPStatus.SERVICE_UNAVAILABLE,
                    {
                        "ok": False,
                        "error_code": "capacity_exhausted",
                        "error": f"Core HTTP {capacity} capacity exhausted; retry later.",
                    },
                )
                return False

            def _bound_wait(self, query: CoreQuery) -> CoreQuery:
                """Serve a job wait as a bounded poll which its client can repeat.

                The server cannot see a client leave while its handler waits, so a
                long wait would keep capacity for nobody. When every waiting place
                is taken, answer with the job's current state instead.
                """
                if not is_wait(query.name):
                    return query
                limit = 0.0
                if self.server.admit_wait_request():
                    self._request_buffers.callback(self.server.release_wait_request)
                    limit = REMOTE_WAIT_S
                return dataclasses.replace(
                    query, payload=bounded_payload(query.payload, limit)
                )

            def _send_json(self, status: int, payload: dict[str, Any]) -> None:
                """
                Encode an entire JSON response and send its status, byte length, close header, and body.

                Strict wire conversion enforces the shared eight MiB response budget.
                Encoding reserves capacity in the aggregate raw-buffer budget.
                Encoding happens before headers; socket failures can occur after
                a partial response and are not recovered here.

                Example:
                    >>> handler._send_json(200, {"ok": True})  # doctest: +SKIP


                :param status: HTTP status code converted to an integer for send_response.
                :param payload: Dictionary serializable by the standard JSON encoder.
                :return: ``None`` after writing and flushing the UTF-8 response bytes.
                """
                from LiuXin_alpha.core.transport.bounds import BufferCapacityError
                from LiuXin_alpha.core.transport.encoding import encoded_response
                from LiuXin_alpha.core.wire import CoreWireError

                # Encode before headers. Slow clients retain one small scratch
                # buffer, rather than a maximum-sized response reservation.
                with ExitStack() as response:
                    try:
                        try:
                            output, size = response.enter_context(
                                encoded_response(payload, daemon._buffers)
                            )
                        except CoreWireError:
                            status = HTTPStatus.INTERNAL_SERVER_ERROR
                            # The command may have committed. Its ID lets the
                            # client resolve the outcome instead of guessing.
                            command_id = payload.get("command_id")
                            if not isinstance(command_id, str) or len(command_id) > 256:
                                command_id = None
                            output, size = response.enter_context(
                                encoded_response(
                                    {
                                        "ok": False,
                                        "error_code": "response_limit",
                                        "error": "Core response exceeds wire limits.",
                                        "command_id": command_id,
                                    },
                                    daemon._buffers,
                                )
                            )
                    except BufferCapacityError, OSError:
                        data = (
                            b'{"ok": false, "error_code": "capacity_exhausted", '
                            b'"error": "Response buffer budget exhausted; retry later."}'
                        )
                        self.connection.settimeout(1.0)
                        self.send_response(HTTPStatus.SERVICE_UNAVAILABLE)
                        self.send_header(
                            "Content-Type", "application/json; charset=utf-8"
                        )
                        self.send_header("Content-Length", str(len(data)))
                        self.send_header("Connection", "close")
                        self.send_header("Retry-After", "1")
                        self.end_headers()
                        self.wfile.write(data)
                        self.wfile.flush()
                        return
                    deadline = time.monotonic() + 30.0
                    self.connection.settimeout(30.0)
                    self.send_response(int(status))
                    self.send_header("Content-Type", "application/json; charset=utf-8")
                    self.send_header("Content-Length", str(size))
                    self.send_header("Connection", "close")
                    if status == HTTPStatus.SERVICE_UNAVAILABLE:
                        self.send_header("Retry-After", "1")
                    self.end_headers()
                    while chunk := output.read(16 * 1024):
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise TimeoutError("Core HTTP response deadline exceeded")
                        self.connection.settimeout(remaining)
                        self.wfile.write(chunk)
                    self.wfile.flush()

            def _send_core_error(
                self,
                status: int,
                exc: BaseException,
            ) -> None:
                """
                Classify a Core failure, wire-encode its details, and send a structured error envelope.

                The exception message remains text. Classification, wire conversion,
                encoding, and socket-write errors can themselves propagate.

                Example:
                    >>> handler._send_core_error(400, error)  # doctest: +SKIP


                :param status: HTTP status selected by the route's error policy.
                :param exc: Failure whose code/details and message are exposed to the caller.
                :return: ``None`` after sending a false-ok response with error metadata.
                """
                code, details = core_error_details(exc)
                self._send_json(
                    status,
                    {
                        "ok": False,
                        "error": str(exc),
                        "error_code": code,
                        "error_details": to_wire(details),
                    },
                )

            def _read_json_body(self) -> dict[str, Any]:
                """
                Validate Content-Length, read that many requested bytes, and parse a UTF-8 JSON object.

                Missing/zero, negative, malformed, and oversized declarations are
                rejected before reading. A single 30-second body deadline includes slow
                partial reads; early EOF and ambiguous framing are rejected.
                Chunked transfer decoding is unsupported.

                Example:
                    >>> payload = handler._read_json_body()  # doctest: +SKIP


                :return: Parsed dictionary body without validating endpoint-specific fields.
                :raises ValueError: For invalid declared length, malformed UTF-8/JSON, or nonobject JSON.
                """
                if self.headers.get("Transfer-Encoding") is not None:
                    raise ValueError("Transfer-Encoding is unsupported")
                if len(self.headers.get_all("Content-Length", [])) != 1:
                    raise ValueError("Exactly one Content-Length is required")
                raw_length = self.headers.get("Content-Length", "").strip()
                if not raw_length.isascii() or not raw_length.isdecimal():
                    raise ValueError("Invalid Content-Length header")
                content_length = daemon.validate_request_body_length(int(raw_length))
                self.rfile.reset(30.0)
                self._request_buffers.enter_context(
                    daemon._buffers.reserve(content_length)
                )
                with daemon._buffers.reserve(content_length):
                    raw = self.rfile.read(content_length)
                    try:
                        payload = json.loads(raw.decode("utf-8"))
                    except (ValueError, RecursionError) as exc:
                        raise ValueError(f"Malformed JSON body: {exc}") from exc
                    if not isinstance(payload, dict):
                        raise ValueError("JSON payload must be an object")
                    return to_wire(payload, max_bytes=daemon.max_request_bytes)

            def _authorize_request(self, *, body: bool = False) -> bool:
                """Reject browser, host, credential and media-type failures before dispatch.

                Example:
                    >>> allowed = handler._authorize_request(body=True)  # doctest: +SKIP
                """
                if (
                    self.headers.get("Origin") is not None
                    or self.headers.get("Sec-Fetch-Site", "").lower() == "cross-site"
                ):
                    self._send_json(
                        HTTPStatus.FORBIDDEN,
                        {
                            "ok": False,
                            "error": "Browser-origin RPC is not supported.",
                            "error_code": "permission_denied",
                        },
                    )
                    return False
                host = self.headers.get("Host", "").lower()
                server_host, server_port = daemon.server_address
                allowed = set(daemon.policy.allowed_hosts)
                allowed.add(f"{daemon.host.lower()}:{server_port}")
                allowed.add(f"{server_host.lower()}:{server_port}")
                if server_host == "127.0.0.1":
                    allowed.add(f"localhost:{server_port}")
                if len(self.headers.get_all("Host", [])) != 1 or host not in allowed:
                    self._send_json(
                        HTTPStatus.FORBIDDEN,
                        {
                            "ok": False,
                            "error": "Unrecognized HTTP Host.",
                            "error_code": "permission_denied",
                        },
                    )
                    return False
                expected = daemon.policy.bearer_token
                if expected is not None:
                    scheme, _, token = self.headers.get("Authorization", "").partition(
                        " "
                    )
                    if (
                        len(self.headers.get_all("Authorization", [])) != 1
                        or scheme.lower() != "bearer"
                        or not token.isascii()
                        or not secrets.compare_digest(token, expected)
                    ):
                        self._send_json(
                            HTTPStatus.UNAUTHORIZED,
                            {
                                "ok": False,
                                "error": "Valid bearer authentication required.",
                                "error_code": "authentication_required",
                            },
                        )
                        return False
                if body and (
                    len(self.headers.get_all("Content-Type", [])) != 1
                    or self.headers.get_content_type() != "application/json"
                    or self.headers.get_content_charset("utf-8").lower() != "utf-8"
                ):
                    self._send_json(
                        HTTPStatus.UNSUPPORTED_MEDIA_TYPE,
                        {
                            "ok": False,
                            "error": "UTF-8 application/json is required.",
                            "error_code": "unsupported_media_type",
                        },
                    )
                    return False
                return True

            def _resolve_relative_path(self) -> str | None:
                """
                Remove the literal namespace prefix from the parsed URL path when it matches a complete segment boundary.

                Query text is ignored. Percent escapes are not decoded and interior
                slashes/segments are not normalized. Exact namespace matches become
                slash; paths outside a configured prefix return None.

                Example:
                    >>> path = handler._resolve_relative_path()  # doctest: +SKIP


                :return: Relative route path, slash for an empty/root match, or ``None`` for another namespace.
                """
                parsed = urllib.parse.urlparse(self.path)
                raw_path = str(parsed.path or "")
                prefix = daemon.base_path
                if prefix:
                    if raw_path == prefix:
                        return "/"
                    if raw_path.startswith(prefix + "/"):
                        return raw_path[len(prefix) :]
                    return None
                return raw_path or "/"

            @staticmethod
            def _safe_int(value: str, default: int) -> int:
                """
                Integer-convert a query value or convert the supplied default after an ordinary conversion failure.

                No sign/range constraint is applied, and failure to convert the
                fallback is not caught again.

                Example:
                    >>> _Handler._safe_int("bad", 0)  # doctest: +SKIP
                    0


                :param value: Query text to parse as an integer.
                :param default: Fallback value converted to int when parsing fails.
                :return: Parsed or fallback integer.
                """
                try:
                    return int(value)
                except Exception:
                    return int(default)

            @staticmethod
            def _safe_float(value: str, default: float) -> float:
                """
                Float-convert a query value or its fallback without rejecting nonfinite numbers.

                Example:
                    >>> _Handler._safe_float("bad", 10.0)  # doctest: +SKIP
                    10.0


                :param value: Query text to parse as a float.
                :param default: Fallback converted to float after a conversion exception.
                :return: Parsed or fallback float, with range policy left to the route.
                """
                try:
                    return float(value)
                except Exception:
                    return float(default)

            @staticmethod
            def _safe_bool(value: str, default: bool) -> bool:
                """
                Parse common case-insensitive boolean words, truth-converting the fallback for unknown tokens.

                Example:
                    >>> _Handler._safe_bool(" YES ", False)  # doctest: +SKIP
                    True


                :param value: Query value stringified, stripped, and lowercased before matching.
                :param default: Fallback truth value for tokens outside the accepted true/false sets.
                :return: Parsed true/false value or bool(default).
                """
                token = str(value).strip().lower()
                if token in {"1", "true", "yes", "on"}:
                    return True
                if token in {"0", "false", "no", "off"}:
                    return False
                return bool(default)

            def do_GET(self) -> None:
                """
                Serve health, introspection, and one-event polling, returning 404 for unmatched namespaces/routes.

                Uses the first nonblank value of repeated query parameters. Health
                and description handler failures become structured 500 responses;
                event retrieval and response-writing failures are not caught by
                those blocks. HTTP polling timeouts are clamped to zero through
                sixty seconds after permissive parsing.

                Example:
                    >>> handler.do_GET()  # doctest: +SKIP


                :return: ``None`` after sending the selected response or error response.
                """
                if not self._authorize_request():
                    return
                rel_path = self._resolve_relative_path()
                if rel_path is None:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"ok": False, "error": "Unknown endpoint namespace."},
                    )
                    return

                parsed = urllib.parse.urlparse(self.path)
                query = urllib.parse.parse_qs(parsed.query, keep_blank_values=False)

                if not self._admit_operation(
                    "health.live" if rel_path == "/health" else ""
                ):
                    return

                if rel_path == "/health":
                    try:
                        result = daemon.runtime.execute_query(
                            CoreQuery(name="health.live"),
                            capabilities=daemon.policy.capabilities,
                        ).result
                    except Exception as exc:
                        self._send_core_error(
                            HTTPStatus.FORBIDDEN
                            if isinstance(exc, CoreAuthorizationError)
                            else HTTPStatus.INTERNAL_SERVER_ERROR,
                            exc,
                        )
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": result})
                    return

                if rel_path == "/api/describe":
                    payload: dict[str, Any] = {
                        "include_targets": self._safe_bool(
                            query.get("include_targets", ["0"])[0], False
                        ),
                    }
                    target = str(query.get("target", [""])[0]).strip()
                    if target:
                        payload["target"] = target
                    try:
                        result = daemon.runtime.execute_query(
                            CoreQuery(name="api.describe", payload=payload),
                            capabilities=daemon.policy.capabilities,
                        ).result
                    except Exception as exc:
                        self._send_core_error(
                            HTTPStatus.FORBIDDEN
                            if isinstance(exc, CoreAuthorizationError)
                            else HTTPStatus.INTERNAL_SERVER_ERROR,
                            exc,
                        )
                        return
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": result})
                    return

                if rel_path == "/events/next":
                    if "admin" not in daemon.policy.capabilities:
                        self._send_core_error(
                            HTTPStatus.FORBIDDEN,
                            CoreAuthorizationError(
                                "Global event history requires administrative authority."
                            ),
                        )
                        return
                    after = self._safe_int(query.get("after", ["0"])[0], 0)
                    timeout = self._safe_float(query.get("timeout", ["10"])[0], 10.0)
                    timeout = max(0.0, min(timeout, 60.0))
                    result = daemon.get_next_event(
                        after=after,
                        timeout=timeout,
                        stream=query.get("stream", [None])[0],
                    )
                    self._send_json(HTTPStatus.OK, {"ok": True, "result": result})
                    return

                self._send_json(
                    HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown endpoint."}
                )

            def do_POST(self) -> None:
                """
                Read a JSON envelope and dispatch named query/command routes, exposing validation and execution failures as 400s.

                Wrong namespaces return 404 before body reading. Other unknown
                routes still read/validate a body before their 404, so malformed
                bodies can instead receive 400. Non-dictionary payload fields are
                silently replaced with empty dictionaries; names are stripped and
                non-None IDs/correlation values stringified. Runtime exceptions
                become structured errors, while final asdict/encoding/write errors
                occur outside the execution catch blocks.

                Example:
                    >>> handler.do_POST()  # doctest: +SKIP


                :return: ``None`` after sending an envelope, route error, or payload/execution error response.
                """
                if not self._authorize_request(body=True):
                    return
                rel_path = self._resolve_relative_path()
                if rel_path is None:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"ok": False, "error": "Unknown endpoint namespace."},
                    )
                    return

                try:
                    body = self._read_json_body()
                except (ValueError, TypeError, TimeoutError) as exc:
                    self._send_json(
                        HTTPStatus.BAD_REQUEST, {"ok": False, "error": str(exc)}
                    )
                    return

                if rel_path == "/rpc/query":
                    try:
                        query_name = str(body.get("name", "")).strip()
                        if not query_name:
                            raise ValueError("Query name cannot be blank.")
                        payload = body.get("payload", {})
                        if not isinstance(payload, dict):
                            raise ValueError("Query payload must be an object")
                        query_id = body.get("query_id")
                        correlation_id = body.get("correlation_id")
                        query_envelope_kwargs: dict[str, Any] = {
                            "name": query_name,
                            "payload": dict(
                                payload if isinstance(payload, dict) else {}
                            ),
                        }
                        if query_id is not None:
                            query_envelope_kwargs["query_id"] = str(query_id)
                        if correlation_id is not None:
                            query_envelope_kwargs["correlation_id"] = str(
                                correlation_id
                            )
                        query_envelope = CoreQuery(**query_envelope_kwargs)
                    except Exception as exc:
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {"ok": False, "error": f"Bad query payload: {exc}"},
                        )
                        return

                    if not self._admit_operation(query_envelope.name):
                        return
                    try:
                        query_result = daemon.runtime.execute_query(
                            self._bound_wait(query_envelope),
                            capabilities=daemon.policy.capabilities,
                        )
                    except Exception as exc:
                        self._send_core_error(
                            HTTPStatus.FORBIDDEN
                            if isinstance(exc, CoreAuthorizationError)
                            else HTTPStatus.BAD_REQUEST,
                            exc,
                        )
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        dataclasses.asdict(query_result),
                    )
                    return

                if rel_path == "/rpc/command":
                    try:
                        command_name = str(body.get("name", "")).strip()
                        if not command_name:
                            raise ValueError("Command name cannot be blank.")
                        payload = body.get("payload", {})
                        if not isinstance(payload, dict):
                            raise ValueError("Command payload must be an object")
                        command_id = body.get("command_id")
                        correlation_id = body.get("correlation_id")
                        command_envelope_kwargs: dict[str, Any] = {
                            "name": command_name,
                            "payload": dict(
                                payload if isinstance(payload, dict) else {}
                            ),
                        }
                        if command_id is not None:
                            command_envelope_kwargs["command_id"] = str(command_id)
                        if correlation_id is not None:
                            command_envelope_kwargs["correlation_id"] = str(
                                correlation_id
                            )
                        command_envelope = CoreCommand(**command_envelope_kwargs)
                    except Exception as exc:
                        self._send_json(
                            HTTPStatus.BAD_REQUEST,
                            {
                                "ok": False,
                                "error": f"Bad command payload: {exc}",
                            },
                        )
                        return

                    if not self._admit_operation(command_envelope.name):
                        return
                    try:
                        command_result = daemon.runtime.execute_command(
                            command_envelope, capabilities=daemon.policy.capabilities
                        )
                    except Exception as exc:
                        self._send_core_error(
                            HTTPStatus.FORBIDDEN
                            if isinstance(exc, CoreAuthorizationError)
                            else HTTPStatus.BAD_REQUEST,
                            exc,
                        )
                        return
                    self._send_json(
                        HTTPStatus.OK,
                        dataclasses.asdict(command_result),
                    )
                    return

                self._send_json(
                    HTTPStatus.NOT_FOUND, {"ok": False, "error": "Unknown endpoint."}
                )

        with self._event_lock:
            self._event_stream = str(uuid.uuid4())
            self._event_sequence = 0
            self._events.clear()
            self._event_sizes.clear()
            self._event_bytes = 0
        server = BoundedHTTPServer((self.host, self.port), _Handler)
        server.daemon_threads = True
        thread = threading.Thread(
            target=server.serve_forever, kwargs={"poll_interval": 0.1}, daemon=True
        )
        unsubscribe = None
        try:
            unsubscribe = self.runtime.subscribe(self._on_runtime_event)
            thread.start()
        except BaseException:
            try:
                if unsubscribe is not None:
                    unsubscribe()
            finally:
                server.server_close()
            raise
        self._server, self._thread, self._unsubscribe = server, thread, unsubscribe
        self._running = True

    def stop(self) -> None:
        """Stop the owned listener once without closing the borrowed runtime."""
        with self._lifecycle_lock:
            self._stop_locked()

    def _stop_locked(self) -> None:
        """
        Clear running state, unsubscribe, wake event waiters, and attempt listener shutdown and bounded thread join.

        A false running flag makes this a no-op. Unsubscribe/server-close errors
        are suppressed. The final serving
        thread join waits at most two seconds; request threads are daemon threads
        and are not explicitly awaited here. The runtime and event history remain.

        Example:
            >>> from unittest.mock import Mock
            >>> CoreHttpDaemon(Mock()).stop()


        :return: ``None`` after cleanup attempts or immediately when not marked running.
        """
        if not self._running:
            return

        self._running = False

        if self._unsubscribe is not None:
            try:
                self._unsubscribe()
            except Exception:
                pass
            self._unsubscribe = None

        with self._event_lock:
            self._event_lock.notify_all()

        if self._server is not None:
            try:
                self._server.shutdown()
            except Exception:
                pass
            try:
                self._server.server_close()
            except Exception:
                pass
            self._server = None

        if self._thread is not None:
            self._thread.join(timeout=2.0)
            self._thread = None

    def _on_runtime_event(self, event: CoreEvent) -> None:
        """
        Materialize an event as a detached dataclass dictionary, assign a sequence, and retain only the newest 1,000 records.

        Conversion precedes the condition lock; failures leave sequence/history
        unchanged. The callback does not require a running listener. Enqueue wakes
        all waiters, and old records are dropped without a separate gap marker.

        Example:
            >>> from unittest.mock import Mock
            >>> daemon = CoreHttpDaemon(Mock())
            >>> daemon._on_runtime_event(CoreEvent("event-1", "core-1", "ready", "2026-09-08T00:00:00Z"))
            >>> daemon.get_next_event(after=0, timeout=0)["next_sequence"]
            1


        :param event: Dataclass event converted with asdict before being stored in the daemon's history.
        :return: ``None`` after appending, trimming history if necessary, and notifying event waiters.
        """
        event_payload = to_wire(event, max_bytes=128 * 1024)
        size = len(json.dumps(event_payload, ensure_ascii=True))
        with self._event_lock:
            if event.event_type == "events.resync_required":
                self._event_stream = str(uuid.uuid4())
                self._events.clear()
                self._event_sizes.clear()
                self._event_bytes = 0
                self._event_sequence = 0
            self._event_sequence += 1
            self._events.append((self._event_sequence, event_payload))
            self._event_sizes.append(size)
            self._event_bytes += size
            while len(self._events) > 1000 or self._event_bytes > 8 * 1024 * 1024:
                self._events.pop(0)
                self._event_bytes -= self._event_sizes.pop(0)
            self._event_lock.notify_all()

    def get_next_event(
        self, *, after: int, timeout: float, stream: str | None = None
    ) -> dict[str, Any]:
        """Poll an instance-aware cursor, reporting loss before any later event.

        A gap requires clients to reread authoritative state. The returned cursor
        starts after the observed gap; job recovery uses the durable jobs ledger.
        Payloads are detached so one reader cannot corrupt retained history.
        """
        if type(after) is not int or after < 0:
            raise ValueError("Event sequence must be a nonnegative integer")
        if (
            not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or not 0 <= timeout <= 60
        ):
            raise ValueError(
                "Event timeout must be finite and between zero and 60 seconds"
            )
        with self._event_lock:

            def inspect() -> dict[str, Any]:
                oldest = (
                    self._events[0][0] if self._events else self._event_sequence + 1
                )
                reason = (
                    "restart"
                    if stream is not None and stream != self._event_stream
                    else "cursor_required"
                    if stream is None and after > 0
                    else "overflow"
                    if after < oldest - 1
                    else "invalid_cursor"
                    if after > self._event_sequence
                    else None
                )
                result: dict[str, Any] = {
                    "stream": self._event_stream,
                    "oldest_sequence": oldest,
                    "newest_sequence": self._event_sequence,
                    "gap": reason is not None,
                    "reason": reason,
                    "event": None,
                    "next_sequence": self._event_sequence if reason else after,
                }
                if reason is None:
                    for sequence, event in self._events:
                        if sequence > after:
                            result.update(
                                event={"sequence": sequence, **deepcopy(event)},
                                next_sequence=sequence,
                            )
                            break
                return result

            result = inspect()
            if (
                result["event"] is None
                and not result["gap"]
                and self._running
                and timeout > 0
            ):
                self._event_lock.wait(timeout=timeout)
                result = inspect()
            return result

    def __enter__(self) -> CoreHttpDaemon:
        """
        Start the listener and return this daemon for a with block.

        Failed startup propagates before context-manager exit cleanup can run.

        Example:
            >>> with daemon as running:  # doctest: +SKIP
            ...     print(running.base_url)


        :return: This daemon after start returns successfully.
        """
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """
        Stop the transport on context exit without suppressing the with block's exception.

        The borrowed runtime is not shut down by this operation.

        Example:
            >>> daemon.__exit__(None, None, None)  # doctest: +SKIP


        :param exc_type: Ignored exception type from the with block.
        :param exc: Ignored exception instance from the with block.
        :param tb: Ignored traceback from the with block.
        :return: ``None`` after stop, leaving exception propagation to the context-manager protocol.
        """
        del exc_type, exc, tb
        self.stop()


__all__ = ["CoreHttpDaemon"]
