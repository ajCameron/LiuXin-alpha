"""
Bounded HTTP access for trusted Providers with explicit origin authority.

External Provider packages build on these helpers: a client limited to
configured origins, with finite waits, a response cap, a request interval and
no hidden retries; and a reader that returns bytes as they arrive.

Example:
    >>> client = HttpClient(("https://openlibrary.org",))
    >>> client.origins
    frozenset({'https://openlibrary.org'})
"""

import json
import math
import threading
import time
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import Any, Protocol, cast
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin, urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from LiuXin_alpha.providers.api import ProviderAssetNotFound, ProviderUnavailable


class HttpHeaders(Protocol):
    """
    Read one response header by name, as ``http.client.HTTPMessage`` and a dict do.

    Example:
        >>> headers: HttpHeaders = {"Content-Type": "application/epub+zip"}
        >>> headers.get("Content-Type")
        'application/epub+zip'
    """

    def get(self, name: str, /) -> str | None:
        """
        Return the header's value, or None when it is absent.

        Example:
            >>> response.headers.get("Content-Length")  # doctest: +SKIP
            '1024'


        :param name: Header name; HTTPMessage matches it case-insensitively.
        :return: The header value, or None.
        """
        ...


# Todo: This lot is concievably useful elsewhere - so maybe better in utls?
#   Review note (2026-12-03): yes, though not utils. LiuXin has five HTTP clients
#   or redirect handlers (here, ingest/web/transport.py, core/proxies/remote.py,
#   storage/drivers/http.py and metadata/web_sources/base.py). providers may not
#   import utils (scripts/check_layer_direction.py), and external Provider packages
#   import HttpClient, HttpByteReader and origin from here. A shared client would
#   live in a neutral package that providers may import, re-exported here.
class HttpByteReader:
    """
    Return available HTTP bytes without waiting to fill the caller's buffer.

    ``HTTPResponse.read(size)`` can keep collecting a slow trickle indefinitely.
    Its ``read1`` performs at most one underlying read, allowing the consumer to
    check cancellation and elapsed deadlines between chunks. Context ownership
    and socket timeouts remain with the response owner.

    Example:
        >>> import io
        >>> HttpByteReader(io.BufferedReader(io.BytesIO(b"hello"))).read(3)
        b'hel'
    """

    def __init__(self, response: Any) -> None:
        """
        Borrow a response; the caller keeps closing it.

        Example:
            >>> reader = HttpByteReader(response)  # doctest: +SKIP


        :param response: Open response, or any object with ``read1``.
        :return: None.
        """
        self._response = response

    def read(self, size: int, /) -> bytes:
        """
        Return the bytes one underlying read produces, at most ``size``.

        Example:
            >>> import io
            >>> HttpByteReader(io.BufferedReader(io.BytesIO(b""))).read(10)
            b''


        :param size: Positive maximum number of bytes.
        :return: Up to ``size`` bytes, or empty bytes at end of file.
        :raises ValueError: If size is not a positive int.
        """
        if type(size) is not int or size <= 0:
            raise ValueError("HTTP byte reads require a positive size.")
        return cast(bytes, self._response.read1(size))


def check_media_type(headers: HttpHeaders, expected: str | None) -> None:
    """
    Reject an explicit representation mismatch, such as a login HTML page.

    Parameters after ``;`` and case are ignored. ``application/octet-stream`` is
    accepted for any expectation, and a missing header or expectation passes.

    Example:
        >>> check_media_type({"Content-Type": "application/epub+zip; charset=binary"}, "application/epub+zip")
        >>> check_media_type({"Content-Type": "text/html"}, "application/epub+zip")
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderUnavailable: Source returned a different asset media type.


    :param headers: Response headers.
    :param expected: Media type the advertisement promised, or None.
    :return: None.
    :raises ProviderUnavailable: If both are present and differ.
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

    The origin is the scheme, lowercased host (bracketed for IPv6) and any
    non-default port. URLs with user info, a fragment, or control characters or
    spaces are rejected.

    Example:
        >>> origin("https://OpenLibrary.org:443/works/OL45883W.json")
        'https://openlibrary.org'
        >>> origin("https://user:secret@example.org/")
        Traceback (most recent call last):
        ValueError: Source URL must be HTTP(S), without credentials or fragment.


    :param url: Absolute URL.
    :return: Its origin, such as ``https://example.org:8443``.
    :raises ValueError: If the URL is not a credential-free HTTP(S) URL.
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
    """
    Follow at most three same-origin redirects, within the configured origins.

    A cross-origin redirect is refused even between configured origins, because
    request headers and query-string keys would follow it.

    Example:
        >>> _Redirects(frozenset({"https://example.org"})).max_redirections
        3
    """

    max_repeats = 1
    max_redirections = 3

    def __init__(self, allowed: frozenset[str]) -> None:
        """
        Store the configured origins.

        Example:
            >>> sorted(_Redirects(frozenset({"https://example.org"})).allowed)
            ['https://example.org']


        :param allowed: Canonical origins the client may contact.
        :return: None.
        """
        self.allowed = allowed

    def redirect_request(
        self, req: Request, fp: Any, code: int, msg: str, headers: Any, newurl: str
    ) -> Request | None:
        """
        Check a redirect's target before urllib follows it.

        Example:
            >>> handler.redirect_request(req, fp, 302, "Found", headers, "/next")  # doctest: +SKIP


        :param req: Request being redirected.
        :param fp: Response body, passed through to urllib.
        :param code: Redirect status code.
        :param msg: Status reason, passed through to urllib.
        :param headers: Response headers, passed through to urllib.
        :param newurl: Location target, possibly relative.
        :return: The new request from urllib, or None when urllib declines.
        :raises ProviderUnavailable: If the target is outside the configured origins
            or on a different origin from the request.
        """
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
#   Review note (2026-12-03): see the note on HttpByteReader above.
class HttpClient:
    """
    Identity-encoded reads with finite waits, response caps and no hidden retries.

    Requests go only to the configured origins, at most one per ``interval``
    seconds across threads. Errors never include the URL or headers, which may
    hold credentials.

    Example:
        >>> client = HttpClient(("https://openlibrary.org",), timeout=10)
        >>> client.json("https://openlibrary.org/works/OL45883W.json")  # doctest: +SKIP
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
        """
        Validate the limits and canonicalize the origins; nothing is contacted.

        Example:
            >>> HttpClient(("https://example.org",), timeout=0)
            Traceback (most recent call last):
            ValueError: HTTP timeout/interval must be finite and positive/nonnegative.


        :param origins: URLs or origins the client may contact.
        :param timeout: Socket timeout, and read's total time budget, in seconds.
        :param max_bytes: Largest response read() and json() accept.
        :param interval: Minimum seconds between request starts.
        :param headers: Extra headers sent with every request.
        :return: None.
        :raises ValueError: If a limit is invalid or an origin is not a
            credential-free HTTP(S) URL.
        """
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
        """
        Open one GET request and yield the response, closing it on exit.

        Only a 200 response with identity encoding is yielded. 404 and 410 become
        ProviderAssetNotFound; other failures become ProviderUnavailable.

        Example:
            >>> with client.open("https://example.org/book.epub") as response:  # doctest: +SKIP
            ...     first = HttpByteReader(response).read(65536)


        :param url: URL on a configured origin.
        :param credential_headers: Headers for this request only, such as an API key.
        :return: A context manager yielding the open response.
        :raises ProviderUnavailable: If the URL is outside the configured origins,
            the response is not 200 identity-encoded, or the request fails.
        :raises ProviderAssetNotFound: If the source answers 404 or 410.
        """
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
        """
        Read a whole response, enforcing the size cap, time budget and declared length.

        Example:
            >>> body = client.read("https://openlibrary.org/works/OL45883W.json")  # doctest: +SKIP


        :param url: URL on a configured origin.
        :param credential_headers: Headers for this request only, such as an API key.
        :return: The response body.
        :raises ProviderUnavailable: If the body exceeds max_bytes or the time
            budget, is shorter than Content-Length, or the request fails.
        :raises ProviderAssetNotFound: If the source answers 404 or 410.
        """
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
        """
        Read a response and decode it as a JSON object.

        Example:
            >>> work = client.json("https://openlibrary.org/works/OL45883W.json")  # doctest: +SKIP


        :param url: URL on a configured origin.
        :return: The decoded object.
        :raises ProviderUnavailable: If the body is not a JSON object, or as read does.
        :raises ProviderAssetNotFound: If the source answers 404 or 410.
        """
        try:
            value = json.loads(self.read(url))
            if not isinstance(value, dict):
                raise ValueError
            return cast(dict[str, Any], value)
        except ValueError, UnicodeError, RecursionError:
            raise ProviderUnavailable(
                "Source returned malformed JSON metadata."
            ) from None
