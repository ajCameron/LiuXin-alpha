"""Bounded HTTP access for trusted Providers with explicit origin authority."""

import json
import math
import threading
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import Any, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .api import ProviderAssetNotFound, ProviderUnavailable


# Todo: This lot is concievably useful elsewhere - so maybe better in utls?
class HttpByteReader:
    """
    Return available HTTP bytes without waiting to fill the caller's buffer.

    ``HTTPResponse.read(size)`` can keep collecting a slow trickle indefinitely.
    Its ``read1`` performs at most one underlying read, allowing the consumer to
    check cancellation and elapsed deadlines between chunks. Context ownership
    and socket timeouts remain with the response owner.
    """

    def __init__(self, response: Any) -> None:
        self._response = response

    def read(self, size: int, /) -> bytes:
        if type(size) is not int or size <= 0:
            raise ValueError("HTTP byte reads require a positive size.")
        return cast(bytes, self._response.read1(size))


# Todo: We shhhould be able to type headers with a protocol
def check_media_type(headers: Any, expected: str | None) -> None:
    """
    Reject an explicit representation mismatch, such as a login HTML page.

    :param headers:
    :param expected:
    :return:
    """
    actual = headers.get("Content-Type")
    if expected and actual:
        actual = actual.split(";", 1)[0].strip().lower()
        wanted = expected.split(";", 1)[0].strip().lower()
        if actual not in (wanted, "application/octet-stream"):
            raise ProviderUnavailable("Source returned a different asset media type.")


def origin(url: str) -> str:
    """
    Validate a credential-free HTTP(S) URL and return its canonical origin.

    :param url:
    :return:
    """
    parsed = urlsplit(url)
    if (
        parsed.scheme not in ("http", "https")
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
        or any(ord(c) < 33 for c in url)
    ):
        raise ValueError("Source URL must be HTTP(S), without credentials or fragment.")
    port = parsed.port
    host = parsed.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    suffix = (
        ""
        if port is None or (parsed.scheme, port) in (("https", 443), ("http", 80))
        else f":{port}"
    )
    return f"{parsed.scheme}://{host}{suffix}"


class _Redirects(HTTPRedirectHandler):
    max_repeats = 1
    max_redirections = 3

    def __init__(self, allowed: frozenset[str]) -> None:
        self.allowed = allowed

    def redirect_request(
        self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> Request | None:
        target = urljoin(req.full_url, newurl)
        if origin(target) not in self.allowed:
            raise ProviderUnavailable("Redirect is outside configured source origins.")
        # A redirect cannot move credentials (including query-string API keys).
        if origin(target) != origin(req.full_url):
            raise ProviderUnavailable(
                "Cross-origin redirects require a new explicit request."
            )
        return super().redirect_request(req, fp, code, msg, headers, target)


# Todo: This is definitely a utils thing...
class HttpClient:
    """
    Identity-encoded reads with finite waits, response caps and no hidden retries.
    """

    def __init__(
        self,
        origins: tuple[str, ...],
        *,
        timeout: float = 20,
        max_bytes: int = 4 * 1024 * 1024,
        interval: float = 1,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        if (
            not math.isfinite(timeout)
            or timeout <= 0
            or not math.isfinite(interval)
            or interval < 0
        ):
            raise ValueError(
                "HTTP timeout/interval must be finite and positive/nonnegative."
            )
        if type(max_bytes) is not int or max_bytes <= 0:
            raise ValueError("HTTP metadata limit must be positive.")
        self.origins = frozenset(origin(item) for item in origins)
        self.timeout, self.max_bytes, self.interval = timeout, max_bytes, interval
        self._headers = dict(headers or {})
        self._lock = threading.Lock()
        self._next = 0.0

    @contextmanager
    def open(
        self, url: str, *, credential_headers: Mapping[str, str] | None = None
    ) -> Generator[Any]:
        if origin(url) not in self.origins:
            raise ProviderUnavailable("URL is outside configured source origins.")
        with self._lock:
            delay = max(0, self._next - time.monotonic())
            if delay:
                time.sleep(delay)
            self._next = time.monotonic() + self.interval
        headers = {
            "User-Agent": "LiuXin-Providers/1",
            "Accept-Encoding": "identity",
            **self._headers,
            **dict(credential_headers or {}),
        }
        response = None
        try:
            response = build_opener(_Redirects(self.origins)).open(
                Request(url, headers=headers), timeout=self.timeout
            )
            if (
                response.status != 200
                or response.headers.get("Content-Encoding", "identity").lower()
                != "identity"
            ):
                raise ProviderUnavailable("Unexpected source representation.")
            yield response
        except HTTPError as exc:
            exc.close()
            if exc.code in (404, 410):
                raise ProviderAssetNotFound("Source resource is unavailable.") from None
            raise ProviderUnavailable(
                f"Source HTTP request failed ({exc.code})."
            ) from None
        except URLError, OSError:
            # Do not retain URLs/headers containing credentials in the public error.
            raise ProviderUnavailable("Source connection or read failed.") from None
        finally:
            if response is not None:
                response.close()

    def read(
        self, url: str, *, credential_headers: Mapping[str, str] | None = None
    ) -> bytes:
        with self.open(url, credential_headers=credential_headers) as response:
            length = response.headers.get("Content-Length")
            if length is not None and (
                not length.isdecimal() or int(length) > self.max_bytes
            ):
                raise ProviderUnavailable("Source metadata exceeds the response limit.")
            deadline = time.monotonic() + self.timeout
            reader = HttpByteReader(response)
            chunks: list[bytes] = []
            count = 0
            while True:
                if time.monotonic() > deadline:
                    raise ProviderUnavailable(
                        "Source metadata exceeded its time budget."
                    )
                chunk = reader.read(min(65536, self.max_bytes + 1 - count))
                if not chunk:
                    break
                count += len(chunk)
                if count > self.max_bytes:
                    raise ProviderUnavailable(
                        "Source metadata exceeds the response limit."
                    )
                chunks.append(chunk)
            if length is not None and count != int(length):
                raise ProviderUnavailable("Source metadata was truncated.")
            return b"".join(chunks)

    def json(self, url: str) -> dict[str, Any]:
        try:
            value = json.loads(self.read(url))
            if not isinstance(value, dict):
                raise ValueError
            return cast(dict[str, Any], value)
        except ValueError, UnicodeError, RecursionError:
            raise ProviderUnavailable(
                "Source returned malformed JSON metadata."
            ) from None
