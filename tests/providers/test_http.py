"""Real HTTP transport bounds and redirect credential containment on loopback."""

import threading
from contextlib import contextmanager
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from LiuXin_alpha.providers.api import ProviderAssetNotFound, ProviderUnavailable
from LiuXin_alpha.providers.http import HttpByteReader, HttpClient, origin


@pytest.fixture
def server():
    routes, calls = {}, []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            calls.append((self.path, dict(self.headers)))
            status, headers, body = routes.get(self.path, (404, {}, b""))
            self.send_response(status)
            for key, value in headers.items():
                self.send_header(key, str(value))
            self.end_headers()
            try:
                if callable(body):
                    body(self.wfile)
                else:
                    self.wfile.write(body)
            except BrokenPipeError, ConnectionResetError:
                pass

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=httpd.serve_forever, daemon=True)
    worker.start()
    try:
        yield f"http://127.0.0.1:{httpd.server_port}", routes, calls
    finally:
        httpd.shutdown()
        worker.join(5)
        httpd.server_close()


@pytest.mark.parametrize(
    "status,headers,body",
    [
        (200, {"Content-Length": 5000}, b"x"),
        (200, {}, b"x" * 1025),
        (200, {"Content-Length": 9}, b"short"),
        (200, {"Content-Encoding": "gzip"}, b"gzip"),
        (206, {}, b"partial"),
        (429, {}, b"limited"),
        (503, {}, b"down"),
    ],
)
def test_http_bounds_statuses_and_no_retry(server, status, headers, body):
    base, routes, calls = server
    routes["/data"] = status, headers, body
    client = HttpClient((base,), interval=0, max_bytes=1024, timeout=1)
    with pytest.raises(ProviderUnavailable):
        client.read(base + "/data")
    assert len(calls) == 1


def test_http_redirects_are_bounded_and_preserve_same_origin_only(server):
    base, routes, calls = server
    client = HttpClient((base, "http://localhost:9"), interval=0)
    routes["/start"] = 302, {"Location": "/done"}, b""
    routes["/done"] = 200, {"Content-Length": 4}, b"done"
    assert (
        client.read(base + "/start", credential_headers={"Authorization": "secret"})
        == b"done"
    )
    assert calls[-1][1]["Authorization"] == "secret"
    routes["/start"] = 302, {"Location": "http://localhost:9/steal"}, b""
    with pytest.raises(ProviderUnavailable, match="Cross-origin"):
        client.read(base + "/start", credential_headers={"Authorization": "secret"})
    assert len(calls) == 3
    routes["/loop"] = 302, {"Location": "/loop"}, b""
    with pytest.raises(ProviderUnavailable):
        client.read(base + "/loop")
    assert len(calls) < 9


def test_json_errors_and_error_messages_do_not_contain_secrets(server):
    base, routes, calls = server
    client = HttpClient((base,), interval=0)
    routes["/bad?key=secret"] = 403, {}, b"secret"
    with pytest.raises(ProviderUnavailable) as caught:
        client.json(base + "/bad?key=secret")
    assert "secret" not in str(caught.value)
    routes["/json"] = 200, {}, b'{"broken"'
    with pytest.raises(ProviderUnavailable, match="JSON"):
        client.json(base + "/json")
    with pytest.raises(ProviderAssetNotFound):
        client.read(base + "/missing")


@pytest.mark.parametrize(
    "url",
    [
        "file:///etc/passwd",
        "https://user:pass@example.com/",
        "http://example.com/#frag",
        "http://example.com/\r\nX: bad",
        "http://example.com:99999/",
    ],
)
def test_bad_origins_rejected_before_io(url):
    with pytest.raises(ValueError):
        origin(url)


def test_login_html_cannot_masquerade_as_an_advertised_ebook():
    from LiuXin_alpha.providers.http import check_media_type

    with pytest.raises(ProviderUnavailable, match="media type"):
        check_media_type(
            {"Content-Type": "text/html; charset=utf-8"}, "application/epub+zip"
        )
    check_media_type({"Content-Type": "application/epub+zip"}, "application/epub+zip")


def test_stream_returns_available_bytes_before_the_requested_buffer_is_full(server):
    base, routes, _ = server
    consumed = threading.Event()

    def body(stream):
        stream.write(b"a")
        stream.flush()
        if consumed.wait(3):
            stream.write(b"b")

    routes["/slow"] = 200, {"Content-Length": 2}, body
    client = HttpClient((base,), interval=0, timeout=1)
    try:
        with client.open(base + "/slow") as response:
            reader = HttpByteReader(response)
            assert reader.read(2) == b"a"
            consumed.set()
            assert reader.read(2) == b"b"
            assert reader.read(2) == b""
    finally:
        consumed.set()


def test_trickled_metadata_still_has_an_elapsed_read_deadline(monkeypatch):
    from LiuXin_alpha.providers import http

    now = [0.0]
    reads = []

    class Response:
        headers = {}

        def read1(self, size):
            reads.append(size)
            now[0] += 0.6
            return b"x"

        def read(self, size):
            pytest.fail("A filling read prevents elapsed deadline checks")

    @contextmanager
    def opened(*args, **kwargs):
        yield Response()

    client = HttpClient(("https://example.test",), interval=0, timeout=1)
    monkeypatch.setattr(client, "open", opened)
    monkeypatch.setattr(http.time, "monotonic", lambda: now[0])
    with pytest.raises(ProviderUnavailable, match="time budget"):
        client.read("https://example.test/")
    assert len(reads) == 2
