"""Run every kind of job through one Core, on a library of any size, and time it.

The script builds a library of small but realistic books, then uses it as a person would:
scan, import, plan and write metadata, browse, crawl, copy, damage and repair, archive, back
up. Everything goes through Core's public commands. A client browses the whole time, so each
stage also says how long a reader waited.

A stage passes only if what it left behind is right, not merely if its job succeeded. The run
fails if Core offers a kind of job which no stage used.

Examples:
    python scripts/run_end_to_end.py
    python scripts/run_end_to_end.py --books 20000 --work /data/e2e --profile
    python scripts/run_end_to_end.py --only build,create,sync,metadata,browse
    python scripts/run_end_to_end.py --library large.sqlite --books 200 --profile

``report.json`` in managed evidence or ``--reports`` holds the results, and ``output.txt``
what LiuXin printed. An explicit ``--work`` keeps its library and reports. With
``--profile``, each stage gets a ``profile-<stage>.txt`` of collapsed stacks, which
flame graph tools read.
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import os
import platform
import random
import shutil
import struct
import sys
import tempfile
import threading
import time
import traceback
import zipfile
import zlib
from collections import Counter
from collections.abc import Callable, Iterator
from contextlib import (
    ExitStack,
    contextmanager,
    redirect_stderr,
    redirect_stdout,
    suppress,
)
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

WORDS = """
river stone winter garden shadow letter harbour silver empire morning thread machine
island history silence market bridge forest mirror journey captain theory kingdom window
summer orchard engine cathedral colour voyage memory lantern ocean valley clockwork music
republic mountain secret daughter station archive meadow thunder language compass tower
""".split()
FIRST = (
    "Ada Bram Chloé Dmitri Eleni Femi Grace Hiroshi Inés Jürgen Kofi Lena Mário".split()
)
LAST = """
Abbott Baptiste Çelik Dvořák Eriksson Fairweather García Hughes Ito Jansen Kowalski
Lindqvist Müller Nguyễn O'Brien Petrov Quill Rossi Søndergaard Tanaka
""".split()
TAGS = "Fiction,History,Science,Travel,Poetry,Mystery,Biography,Nature".split(",")


# --- a library ---------------------------------------------------------------------------


class Books:
    """Describe a repeatable library: the same seed always gives the same files."""

    def __init__(self, count: int, kib: int, seed: int) -> None:
        self.count, self.kib, self.seed = count, kib, seed

    def book(self, number: int) -> dict[str, Any]:
        """Choose one book's facts. Every fiftieth is a second copy of an earlier one."""
        if number % 50 == 49:
            return {**self.book(number - 25), "copy": number}
        pick = random.Random(self.seed * 1_000_003 + number)
        writer = random.Random(pick.randrange(max(1, self.count // 4)))
        title = " ".join(pick.sample(WORDS, pick.randint(2, 5))).capitalize()
        return {
            "number": number,
            "title": f"{title} {number}" if pick.random() < 0.1 else title,
            "author": f"{writer.choice(FIRST)} {writer.choice(LAST)}",
            "language": pick.choice(("en", "en", "en", "fr", "de")),
            "publisher": f"{pick.choice(WORDS).capitalize()} Press",
            "date": f"{pick.randint(1890, 2025)}-{pick.randint(1, 12):02}-15",
            "tags": pick.sample(TAGS, 2),
            "isbn": _isbn(number),
            "kib": self.kib,
            "size": int(self.kib * 1024 * pick.lognormvariate(-0.3, 0.8)),
        }

    def write(self, folder: Path) -> Counter[str]:
        """Write the books as Author/Title/file, with the clutter real folders have."""
        made: Counter[str] = Counter()
        for number in range(self.count):
            book = self.book(number)
            name = _file_name(book["title"])
            home = folder / _file_name(book["author"]) / f"{name} ({number})"
            home.mkdir(parents=True, exist_ok=True)
            if number % 200 == 199:
                (home / f"{name}.epub").write_bytes(b"PK\x03\x04 not really a book")
                made["damaged"] += 1
                continue
            _write_epub(home / f"{name}.epub", book)
            made["epub"] += 1
            if number % 10 == 3:
                (home / f"{name}.txt").write_text(
                    f"{book['title']}\n\n{_prose(book, 40)}\n", encoding="utf-8"
                )
                made["txt"] += 1
            if number % 7 == 0:
                (home / "cover.jpg").write_bytes(b"\xff\xd8\xff not an ebook")
                made["other"] += 1
        return made


def _isbn(number: int) -> str:
    body = f"978{number:09}"
    total = sum(
        int(digit) * (3 if place % 2 else 1) for place, digit in enumerate(body)
    )
    return body + str(-total % 10)


def _file_name(text: str) -> str:
    return text.replace("'", "’")[:80]


def _prose(book: dict[str, Any], sentences: int) -> str:
    pick = random.Random(book["number"])
    return " ".join(
        " ".join(pick.choices(WORDS, k=9)).capitalize() + "." for _ in range(sentences)
    )


def _cover(book: dict[str, Any]) -> bytes | None:
    """Draw a PNG for two books in three, half the size of a typical book here."""
    if book["number"] % 3 == 0:
        return None
    pick, width = random.Random(book["number"]), 64
    height = max(1, book["kib"] * 1024 // 2 // width)
    pixels = b"".join(b"\0" + pick.randbytes(width) for _ in range(height))
    parts = (
        (b"IHDR", struct.pack(">IIBBBBB", width, height, 8, 0, 0, 0, 0)),
        (b"IDAT", zlib.compress(pixels, 0)),
        (b"IEND", b""),
    )
    return b"\x89PNG\r\n\x1a\n" + b"".join(
        struct.pack(">I", len(data))
        + name
        + data
        + struct.pack(">I", zlib.crc32(name + data))
        for name, data in parts
    )


def _write_epub(path: Path, book: dict[str, Any]) -> None:
    """Write a valid EPUB whose bytes depend only on the book."""
    subjects = "".join(f"<dc:subject>{tag}</dc:subject>" for tag in book["tags"])
    cover = _cover(book)
    named = "" if cover is None else '<meta name="cover" content="cover"/>'
    listed = (
        ""
        if cover is None
        else '<item id="cover" href="cover.png" media-type="image/png"/>'
    )
    package = f"""<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="id">
<metadata xmlns:dc="http://purl.org/dc/elements/1.1/"
 xmlns:opf="http://www.idpf.org/2007/opf">
<dc:title>{book["title"]}</dc:title>
<dc:creator opf:role="aut">{book["author"]}</dc:creator>
<dc:language>{book["language"]}</dc:language>
<dc:publisher>{book["publisher"]}</dc:publisher><dc:date>{book["date"]}</dc:date>
<dc:identifier id="id" opf:scheme="ISBN">{book["isbn"]}</dc:identifier>
<dc:description>{_prose(book, 3)}</dc:description>{subjects}{named}
</metadata>
<manifest><item id="text" href="text.xhtml" media-type="application/xhtml+xml"/>
<item id="ncx" href="toc.ncx" media-type="application/x-dtbncx+xml"/>{listed}</manifest>
<spine toc="ncx"><itemref idref="text"/></spine></package>"""
    text = f"""<?xml version="1.0" encoding="utf-8"?>
<html xmlns="http://www.w3.org/1999/xhtml"><head><title>{book["title"]}</title></head>
<body><h1>{book["title"]}</h1><p>{_prose(book, 60)}</p></body></html>"""
    contents = """<?xml version="1.0" encoding="utf-8"?>
<ncx xmlns="http://www.daisy.org/z3986/2005/ncx/" version="2005-1"><head/>
<docTitle><text>Contents</text></docTitle><navMap><navPoint id="one" playOrder="1">
<navLabel><text>Start</text></navLabel><content src="text.xhtml"/></navPoint></navMap>
</ncx>"""
    container = """<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
<rootfiles><rootfile full-path="content.opf"
 media-type="application/oebps-package+xml"/></rootfiles></container>"""
    # A second copy of a book differs only here, as a re-download would.
    picture = random.Random(book.get("copy", book["number"])).randbytes(book["size"])
    with zipfile.ZipFile(path, "w") as archive:
        for name, data, compression in (
            ("mimetype", "application/epub+zip", zipfile.ZIP_STORED),
            ("META-INF/container.xml", container, zipfile.ZIP_DEFLATED),
            ("content.opf", package, zipfile.ZIP_DEFLATED),
            ("toc.ncx", contents, zipfile.ZIP_DEFLATED),
            ("text.xhtml", text, zipfile.ZIP_DEFLATED),
            ("images/plate.bin", picture, zipfile.ZIP_STORED),
            *(() if cover is None else (("cover.png", cover, zipfile.ZIP_STORED),)),
        ):
            entry = zipfile.ZipInfo(name, (2020, 1, 1, 0, 0, 0))
            entry.compress_type = compression
            archive.writestr(entry, data)


# --- measuring ---------------------------------------------------------------------------


class Sampler:
    """Count where every thread is, every few milliseconds. It works on any platform."""

    def __init__(self, interval: float = 0.005) -> None:
        self._interval, self._stop = interval, threading.Event()
        self._stacks: Counter[str] = Counter()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def __enter__(self) -> Sampler:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join()

    def _run(self) -> None:
        own = threading.get_ident()
        while not self._stop.wait(self._interval):
            names = {thread.ident: thread.name for thread in threading.enumerate()}
            for ident, frame in sys._current_frames().items():
                if ident == own:
                    continue
                stack: list[str] = []
                while frame is not None:
                    code = frame.f_code
                    place = Path(code.co_filename)
                    stack.append(f"{place.parent.name}/{place.name}:{code.co_qualname}")
                    frame = frame.f_back  # type: ignore[assignment]
                stack.append(names.get(ident, "thread").split("-")[0])
                self._stacks[";".join(reversed(stack))] += 1

    def write(self, path: Path) -> None:
        """Write collapsed stacks, the commonest first."""
        path.write_text(
            "".join(
                f"{stack} {count}\n" for stack, count in self._stacks.most_common()
            ),
            encoding="utf-8",
        )


class Reader:
    """Browse the library continuously, as somebody at a screen would."""

    def __init__(self, core: Callable[[], Any]) -> None:
        self._core, self._stop = core, threading.Event()
        self.waits: list[float] = []
        self.errors: list[str] = []
        self._thread = threading.Thread(target=self._run, daemon=True, name="reader")

    def start(self) -> None:
        self._thread.start()

    def stop(self) -> None:
        self._stop.set()
        if self._thread.ident is not None:
            self._thread.join(60)

    def _run(self) -> None:
        requests = (("metadata.search", {"limit": 20}), ("browse.works", {}))
        number = 0
        while not self._stop.wait(0.05):
            core = self._core()
            if core is None:
                continue
            name, payload = requests[number % len(requests)]
            number += 1
            started = time.perf_counter()
            try:
                core.query(name, payload)
            except Exception as error:  # Every refusal matters to whoever is reading.
                if self._core() is core:
                    self.errors.append(f"{name}: {type(error).__name__}: {error}"[:300])
            self.waits.append(time.perf_counter() - started)


def _spread(waits: list[float]) -> dict[str, float]:
    if not waits:
        return {}
    ordered = sorted(waits)
    return {
        name: round(ordered[min(len(ordered) - 1, int(len(ordered) * part))] * 1000, 1)
        for name, part in (("p50_ms", 0.5), ("p95_ms", 0.95), ("max_ms", 1.0))
    }


# --- the run -----------------------------------------------------------------------------


class Unavailable(Exception):
    """This machine lacks something the stage needs."""


class Wrong(AssertionError):
    """A stage finished, but not with the right result."""


def check(condition: object, message: object) -> None:
    """Fail the stage unless something is true, even under ``python -O``."""
    if not condition:
        raise Wrong(str(message)[:2000])


class Run:
    """Hold the one Core, the library, and what earlier stages left for later ones."""

    def __init__(
        self, options: argparse.Namespace, work: Path, reports: Path | None = None
    ) -> None:
        self.options, self.work = options, work
        self.reports = reports if reports is not None else work
        self.books = Books(options.books, options.kib, options.seed)
        self.originals, self.managed = work / "originals", work / "managed"
        self.made: Counter[str] = Counter()
        self.core: Any = None
        self.used: set[str] = set()
        self.sites: list[Website] = []
        self.site_files = 0

    @property
    def readable(self) -> int:
        """Count the files a scan for ebooks should find."""
        return self.made["epub"] + self.made["txt"] + self.made["damaged"]

    def open(self, *, create: bool = False) -> None:
        """Open Core with its worker, cache and Provider sources, as the desktop does."""
        from LiuXin_alpha.core.factory import create_core

        self.core = create_core(
            database_path=self.work / "library.sqlite",
            create=create,
            durable_job_path=self.work / "jobs.sqlite",
            provider_sources_directory=str(self.work / "providers"),
            cache_type="schema_backed",
            enable_maintenance=False,
            storage_startup_on_add=True,
        )

    def close(self) -> None:
        """Shut Core down; readers see it gone before it goes."""
        core, self.core = self.core, None
        if core is not None:
            core.shutdown()

    def job(
        self,
        name: str,
        payload: dict[str, Any] | None = None,
        *,
        state: str | None = "succeeded",
    ) -> dict[str, Any]:
        """Submit one job, wait for it, and return its result, however it should end."""
        self.used.add(name)
        identity = uuid4().hex
        accepted = self.core.command(name, payload or {}, command_id=identity)
        job = accepted.get("job_id")
        while job is None:  # Core has it, and is about to hand it to a worker.
            time.sleep(0.05)
            outcome = self.core.query("commands.outcome", {"command_id": identity})
            check(outcome["state"] == "accepted", f"{name}: {outcome}")
            job = outcome.get("job_id")
        # This wait does not hold up Core, unlike asking again and again.
        execution = self.core.query(
            "jobs.result", {"job_id": job, "timeout_s": self.options.job_timeout}
        )["execution"]
        check(execution is not None, f"{name} did not finish")
        ended = "succeeded" if execution["ok"] else "failed"
        check(
            state in (ended, None),
            f"{name} {ended}: {str(execution.get('traceback'))[-800:]} "
            f"{json.dumps(execution.get('result'), default=str)[:1200]}",
        )
        result = execution.get("result")
        return result if isinstance(result, dict) else {"result": result}

    @contextmanager
    def alone(self) -> Iterator[Any]:
        """Lend the library, for the few steps which no public command offers.

        Core owns the catalogue, so anything written around it must hold its lock.
        """
        with self.core._command_lock:
            yield self.core.library

    def rows(self, table: str, **where: Any) -> list[Any]:
        """Read rows straight from the catalogue, to check what a job left there."""
        with self.alone() as library:
            return list(library.db.macros.get_rows(table, where=where or None))

    def count(self, table: str) -> int:
        """Count a table's rows without reading them, since there may be a million."""
        with self.alone() as library:
            return int(library.db.macros.aggregate_rows(table)["count"])

    def store(self, name: str) -> Any:
        """Find one Store by name."""
        found = self.rows("stores", store_name=name)
        check(len(found) == 1, f"{len(found)} Stores are called {name}")
        return found[0]

    def copies(self, store: str, **where: Any) -> list[Any]:
        """Find the Replicas in one Store."""
        return self.rows(
            "asset_replicas",
            asset_replica_store_id=self.store(store)["store_id"],
            **where,
        )


STAGES: dict[str, Callable[[Run], dict[str, Any] | None]] = {}


def stage(function: Callable[[Run], dict[str, Any] | None]) -> Any:
    """Add a stage, in the order they are written."""
    STAGES[function.__name__.replace("_", "-")] = function
    return function


def tool(name: str) -> str:
    """Find an outside program, or leave the stage out."""
    found = shutil.which(name)
    if found is None:
        raise Unavailable(f"{name} is not installed")
    return found


@stage
def build(run: Run) -> dict[str, Any]:
    """Write the library. This is the only stage which does not use Core."""
    run.originals.mkdir()
    run.made = run.books.write(run.originals)
    size = sum(
        path.stat().st_size for path in run.originals.rglob("*") if path.is_file()
    )
    return {**run.made, "mib": round(size / 1024**2, 1)}


@stage
def create(run: Run) -> None:
    """Create the catalogue, or copy the one given, and open it."""
    if run.options.library is not None:
        shutil.copyfile(run.options.library, run.work / "library.sqlite")
    else:
        run.open(create=True)
        run.close()
    run.open()


def _sync(run: Run, mode: str, root: str, name: str, kind: str) -> dict[str, Any]:
    return run.job(
        "sync.store.start",
        {
            "sync_kwargs": {
                "mode": mode,
                "store_root_uri": root,
                "store_name": name,
                "store_kind": kind,
                "source_label": "end-to-end",
                "ebook_extensions": None,
                "compute_hash": True,
                "capture_hashes": False,
                "follow_symlinks": False,
                "attach_store_links": True,
                "refresh_storage_manager": True,
                "max_http_requests_per_hour": 3_600_000.0,
                "rclone_args": [],
                "crawler_recurse": True,
                "crawler_max_depth": 4,
                "crawler_timeout_s": 60.0,
                "crawler_no_parent": True,
                "crawler_span_hosts": False,
                "crawler_respect_robots": True,
                "crawler_user_agent": None,
                "wget_no_verbose": True,
                "wget_args": [],
                "progress_output": False,
            }
        },
    )


@stage
def sync(run: Run) -> dict[str, Any]:
    """Scan the whole library where it is."""
    report = _sync(
        run,
        "local",
        str(run.originals),
        "Originals",
        "on_disk_existing_unmanaged_drive",
    )
    check(report["inserted_replicas"] == run.readable, report)
    check(len(run.copies("Originals")) == run.readable, "Replicas are missing")
    return {"files": run.readable}


@stage
def sync_again(run: Run) -> dict[str, Any]:
    """Scan it again, unchanged."""
    report = _sync(
        run,
        "local",
        str(run.originals),
        "Originals",
        "on_disk_existing_unmanaged_drive",
    )
    check(report["reused_replicas"] == run.readable, report)
    check(report["inserted_replicas"] == 0, report)
    return {"files": run.readable}


@stage
def import_folder(run: Run) -> dict[str, Any]:
    """Import the same folder with managed copies."""
    report = run.job(
        "ingest.disk.start",
        {
            "disk_path": str(run.originals),
            "folder_options": {"copy_root": str(run.managed), "copy_name": "Managed"},
        },
    )
    assets = {row["asset_replica_digital_asset_id"] for row in run.copies("Originals")}
    check(report["copied_assets"] == len(assets), report)
    check(len(run.copies("Managed")) == len(assets), "Managed copies are missing")
    return {"copies": len(assets)}


@stage
def metadata(run: Run) -> dict[str, Any]:
    """Plan and write the books' own metadata, in batches, as the import screen does."""
    store, before = run.store("Originals")["store_id"], run.count("works")
    totals: Counter[str] = Counter()
    seconds: Counter[str] = Counter()
    # The originals are read-only, so covers go with the managed copies.
    managed = any(row["store_name"] == "Managed" for row in run.rows("stores"))
    after, index, stream = None, 1, "end-to-end"
    while totals["works"] < run.options.books_with_metadata:
        started = time.perf_counter()
        planned = run.job(
            "ingest.metadata.plan",
            {
                "store_id": store,
                "stream": stream,
                "batch": 250,
                "after_folder": after,
                "first_index": index,
                "progress_output": False,
            },
        )
        seconds["plan_s"] += time.perf_counter() - started
        totals["batches"] += 1
        count = planned["summary"]["books"] if "books" in planned["summary"] else None
        if planned["last_folder"] is None or planned["last_folder"] == after:
            break
        started = time.perf_counter()
        applied = run.job(
            "ingest.metadata.apply.start",
            {"plan_path": planned["report_path"], "store_id": store},
        )
        seconds["apply_s"] += time.perf_counter() - started
        totals["works"] += applied["summary"]["works_created"]
        totals["covers"] += applied["summary"]["covers_saved"]
        lost = applied["summary"]["not_stored"].get("cover", 0)
        check(not managed or not lost, f"{lost} covers were not saved")
        check(not applied["summary"]["outcomes"].get("failed"), applied["summary"])
        index += count or 250
        after = planned["last_folder"]
        if not planned["summary"]["files_skipped"].get("over_limit"):
            break
    check(run.count("works") == before + totals["works"], "Works are missing")
    check(totals["works"] > 0, "No Works were made")
    check(totals["covers"] > 0 or not managed, "No covers were saved")
    return {**totals, **{name: round(value, 1) for name, value in seconds.items()}}


def _bytes(value: Any) -> bytes:
    """Core answers with bytes, or with their wire form."""
    return value if isinstance(value, bytes) else base64.b64decode(value["base64"])


@stage
def browse(run: Run) -> dict[str, Any]:
    """Search, open and export books."""
    query = run.core.query
    timed: dict[str, list[float]] = {}

    def ask(name: str, payload: dict[str, Any]) -> Any:
        started = time.perf_counter()
        answer = query(name, payload)
        timed.setdefault(name, []).append(time.perf_counter() - started)
        return answer

    works = [row["work_id"] for row in run.rows("works")]
    pick = random.Random(run.options.seed)
    for work in pick.sample(works, min(25, len(works))):
        items = ask("browse.work", {"work_id": work})["item_ids"]
        check(items, f"Work {work} has no Items")
        exported = ask("metadata.opf.export", {"item_id": items[0]})
        check(b"<dc:title" in _bytes(exported["content"]), "An OPF has no title")
        for cover in ask("acquisition.cover", {"work_id": work})["covers"]:
            wanted = {"kind": "image", "id": cover["id"]}
            if run.options.library is None:  # A borrowed library has no files.
                picture = _bytes(ask("acquisition.read", wanted)["content"])
                check(picture.startswith(b"\x89PNG"), "A cover is not a picture")
    for word in pick.sample(WORDS, 10):
        ask("metadata.search", {"query": word})
    ask("browse.categories", {})
    ask("storage.files.list", {"limit": 100})
    return {name: _spread(waits)["p50_ms"] for name, waits in timed.items()}


class Website:
    """Serve some of the books on this machine, as a site a crawler could walk."""

    def __init__(self, root: Path) -> None:
        class Handler(SimpleHTTPRequestHandler):
            def log_message(self, *_: Any) -> None:
                pass

        self._server = ThreadingHTTPServer(
            ("127.0.0.1", 0), partial(Handler, directory=root)
        )
        self.address = f"http://127.0.0.1:{self._server.server_port}/"
        try:
            self._thread = threading.Thread(
                target=self._server.serve_forever, daemon=True
            )
            self._thread.start()
        except BaseException:
            self._server.server_close()
            raise

    def stop(self) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(5)
        if self._thread.is_alive():
            raise RuntimeError("End-to-end website did not stop")


@stage
def start_website(run: Run) -> dict[str, Any]:
    """Put a few hundred books on a website. It stays up until a later stage stops it."""
    root, files = run.work / "site", sorted(run.originals.rglob("*.epub"))[:300]
    for number, path in enumerate(files):
        shelf = root / f"shelf{number // 100}"
        shelf.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, shelf / f"book{number:04}.epub")
    # Register each server immediately so a later startup failure cannot orphan it.
    for _ in range(4):
        run.sites.append(Website(root))  # One Store for each address.
    run.site_files = len(files)
    return {"files": len(files)}


@stage
def crawl_native(run: Run) -> dict[str, Any]:
    """Synchronise a website with the built-in crawler."""
    address = run.sites[0].address
    report = _sync(run, "native", address, "Native site", "native_html_readonly")
    check(report["inserted_files"] == run.site_files, report)
    return {"files": run.site_files}


@stage
def crawl_wget(run: Run) -> dict[str, Any]:
    """Synchronise a website with wget."""
    tool("wget")
    address = run.sites[1].address
    report = _sync(run, "wget", address, "Wget site", "wget_html_readonly")
    check(report["inserted_files"] == run.site_files, report)
    return {"files": run.site_files}


@stage
def ingest_remote_html(run: Run) -> dict[str, Any]:
    """Register a website through the older ingest command."""
    report = run.job(
        "ingest.remote-html.start",
        {
            "kind": "native_html",
            "options": {
                "remote_url": run.sites[2].address,
                "store_name": "Ingested site",
                "max_http_requests_per_hour": 3_600_000.0,
            },
        },
    )
    check(report["inserted_files"] == run.site_files, report)
    return {"files": run.site_files}


@stage
def ingest_web(run: Run) -> dict[str, Any]:
    """Register a website, then download its books into the managed Store."""
    options = {
        "root_url": run.sites[3].address,
        "requests_per_hour": 3_600_000.0,
        "state_directory": str(run.work / "web"),
        "min_free_bytes": 1024**2,
    }
    managed = str(run.store("Managed")["store_uuid"])
    seconds = {}
    for more in ({"mode": "register"}, {"mode": "download", "destination": managed}):
        started = time.perf_counter()
        report = run.job("ingest.web.start", {"options": {**options, **more}})
        seconds[f"{more['mode']}_s"] = round(time.perf_counter() - started, 1)
        check(report["status"] == "complete" and not report["errors"], report)
    check(report["downloaded_files"] == run.site_files, report)
    return {"files": run.site_files, **seconds}


@stage
def provider(run: Run) -> dict[str, Any]:
    """Read a folder as a Provider, then acquire one of its files into a Store."""
    from dataclasses import asdict

    from LiuXin_alpha_plugins.api.providers.errors import ProviderUnavailable

    from LiuXin_alpha.plugins.provider_host import load_provider_plugin
    from LiuXin_alpha.plugins.provider_sources import ProviderSources

    try:
        load_provider_plugin("local-files")
    except ProviderUnavailable as error:
        raise Unavailable(f"LiuXin is not installed as one package: {error}") from error
    source = run.work / "provided"
    source.mkdir()
    (source / "essay.txt").write_text("An essay\n\nIts whole text.", encoding="utf-8")
    sources = ProviderSources(run.work / "providers")
    sources.configure("files", "local-files", {"root": str(source)})
    run.job("providers.refresh.start", {"provider_id": "files"})
    with sources.open("files") as opened:
        record = opened.enumerate_records().items[0]
        asset = opened.assets(record.ref).items[0]
    run.job(
        "providers.acquire.start",
        {
            "ref": asdict(asset.ref),
            "store_uuid": str(run.store("Managed")["store_uuid"]),
            "destination_key": "acquired/essay.txt",
            "expected_revision": asset.revision,
        },
    )
    acquired = (run.managed / "acquired" / "essay.txt").read_bytes()
    check(acquired == (source / "essay.txt").read_bytes(), "The file differs")
    return {"files": 1}


@stage
def convert(run: Run) -> dict[str, Any]:
    """Convert books between formats."""
    source = next(iter(sorted(run.originals.rglob("*.epub"))))
    sizes = {}
    for kind in ("txt", "epub", "fb2"):
        output = run.work / f"converted.{kind}"
        run.job(
            "conversion.start", {"input_path": str(source), "output_path": str(output)}
        )
        sizes[kind] = output.stat().st_size
        check(sizes[kind] > 500, f"The {kind} is nearly empty")
    return sizes


@stage
def online_metadata(run: Run) -> dict[str, Any]:
    """Look up a book and its cover in a source which answers from memory."""
    from LiuXin_alpha.metadata.book.base import calibreMetadata as Metadata
    from LiuXin_alpha.metadata.web_sources.base import Source
    from LiuXin_alpha.plugins import application

    class Memory(Source):
        name = "End-to-end memory"
        description = "Answers from memory."
        capabilities = frozenset(["identify", "cover"])
        touched_fields = frozenset(["title", "authors", "publisher"])

        def identify(self, log, result_queue, abort, title=None, authors=None, **_):
            found = Metadata(title, authors)
            found.publisher = "Memory Press"
            found.source_relevance = 0
            result_queue.put(found)

        def download_cover(self, log, result_queue, abort, **_):
            result_queue.put((self, PNG))

    plugin, installed = Memory(None), application.all_metadata_plugins
    application.all_metadata_plugins = lambda: iter((plugin,))
    question = {"title": "The river machine", "authors": ["Ada Quill"], "timeout_s": 20}
    try:
        found = run.job("metadata.identify.start", question)
        check(found["count"] == 1, found)
        run.job("metadata.covers.start", question)
    finally:
        application.all_metadata_plugins = installed
    return {"results": found["count"]}


PNG = bytes.fromhex(
    "89504e470d0a1a0a0000000d4948445200000001000000010802000000907753de"
    "0000000c49444154789c63f8cfc0000003010100c9fe92ef0000000049454e44ae426082"
)


@stage
def add_source(run: Run) -> dict[str, Any]:
    """Register another folder, and a place for spare copies."""
    other = run.work / "other"
    other.mkdir()
    (other / "leaflet.txt").write_text("A leaflet.", encoding="utf-8")
    run.job(
        "storage.source.register",
        {
            "kind": "unmanaged_disk",
            "options": {"disk_path": str(other), "store_name": "Other"},
        },
    )
    check(len(run.copies("Other")) == 1, "The leaflet was not registered")
    spare = run.work / "spare"
    spare.mkdir()
    with run.alone() as library:
        library.storage.add_store("Spare", "filesystem", spare, read_only=False)
    return {"files": 1}


@stage
def verify(run: Run) -> dict[str, Any]:
    """Check single Replicas, single Assets, and a page of the whole library."""
    for row in run.copies("Managed")[:3]:
        run.job("storage.replica.verify", {"replica_id": row["asset_replica_id"]})
        run.job(
            "storage.asset.verify",
            {"asset_id": row["asset_replica_digital_asset_id"], "all_replicas": True},
        )
    limit = min(1000, len(run.rows("digital_assets")))
    run.job("storage.audit.start", {"limit": limit, "calculate_digests": True})
    return {"audited": limit}


def _on_disk(run: Run, row: Any) -> Path:
    return run.work / "spare" / row["asset_replica_storage_key"]


def _lose(path: Path) -> None:
    path.chmod(0o600)  # Managed files are read-only, which Windows takes seriously.
    path.unlink()


@stage
def copy_files(run: Run) -> dict[str, Any]:
    """Copy files to the spare Store, lose one there, and have it put back."""
    spare = run.store("Spare")["store_id"]
    first, second = (
        row["asset_replica_digital_asset_id"] for row in run.copies("Managed")[:2]
    )
    run.job("storage.asset.restore", {"asset_id": first, "store": spare})
    run.job("storage.file.copy", {"asset_id": second, "store": spare})
    copies = {row["asset_replica_digital_asset_id"]: row for row in run.copies("Spare")}
    check(copies.keys() == {first, second}, "The copies are not in the spare Store")
    # Reconciling reports failure while any file lacks a backup, as they all do here.
    report = run.job("storage.reconcile.apply", {"max_actions": 100}, state=None)
    check(all(action["ok"] for action in report["actions"]), report)
    lost = _on_disk(run, copies[first])
    contents = lost.read_bytes()
    _lose(lost)
    run.job("storage.replica.verify", {"replica_id": copies[first]["asset_replica_id"]})
    now = run.rows("asset_replicas", asset_replica_id=copies[first]["asset_replica_id"])
    check(now[0]["asset_replica_presence_status"] == "missing", "The loss went unseen")
    run.job("storage.asset.restore", {"asset_id": first, "store": spare})
    check(lost.read_bytes() == contents, "The restored file differs")
    check(len(run.copies("Spare")) == len(copies), "Restoring made another record")
    return {"copies": len(copies)}


@stage
def recreate(run: Run) -> dict[str, Any]:
    """Lose the only copy of a file, and make it again from its recorded recipe."""
    from LiuXin_alpha.storage import api

    windows = sys.platform == "win32"
    if windows:  # Git may put another sort, which needs its own libraries, first.
        program = Path(os.environ["SystemRoot"], "System32", "sort.exe")
    else:
        program = Path(tool("sort")).resolve()
    spare = UUID(str(run.store("Spare")["store_uuid"]))

    def keep(data: bytes) -> Any:
        with run.alone() as library:
            return library.storage.ingest_bytes(data, preferred_store_ref=spare)

    lines = [f"{word} {number}" for number, word in enumerate(WORDS)]
    end = "\r\n" if windows else "\n"
    source = keep("".join(line + end for line in lines).encode())
    result = keep("".join(line + end for line in sorted(lines)).encode())
    executor = keep(program.read_bytes()).asset_record
    asset, replica = result.asset_record, result.replica_record
    plan = {"asset_id": int(asset.digital_asset_id)}
    _lose(run.work / "spare" / replica.location.key)
    run.job("storage.replica.verify", {"replica_id": int(replica.replica_id)})
    before = run.core.query("storage.asset.recreation.plan", plan)
    check(not before["can_recreate_exactly"], "It has no recipe yet")
    run.job(
        "storage.asset.recreate",
        {**plan, "expected_state": before["expected_state"]},
        state="failed",
    )
    command = (
        ("index.txt", "/O", "out.txt") if windows else ("-o", "out.txt", "index.txt")
    )
    recorded = api.DigitalAssetDerivationDeclaration(
        asset.digital_asset_id,
        (
            api.DigitalAssetDerivationSourceReference(
                0, digital_asset_id=source.asset_record.digital_asset_id
            ),
        ),
        api.DigitalAssetDerivationKind.CONVERT,
        recipe=api.ReproductionRecipe(
            recipe_type="sort",
            reproducibility=api.Reproducibility.EXACT,
            complete=True,
            inputs=(
                api.ReproductionRecipeInputReference(
                    0,
                    source.asset_record.digital_asset_id,
                    source.asset_record.size_bytes,
                    source.asset_record.digests,
                    "index.txt",
                ),
            ),
            executor=api.ReproductionRecipeArtifactReference(
                program.name,
                executor.digests[0],
                digital_asset_id=executor.digital_asset_id,
            ),
            command=(program.name, *command),
            environment_json=json.dumps(
                {"SystemRoot": os.environ["SystemRoot"]}
                if windows
                else {"LC_ALL": "C"},
                separators=(",", ":"),
            ),
            output_path="out.txt",
            expected_output_size=asset.size_bytes,
            expected_output_digests=asset.digests,
        ),
    )
    with run.alone() as library:
        library.storage.record_digital_asset_derivation(recorded)
    after = run.core.query("storage.asset.recreation.plan", plan)
    check(after["can_recreate_exactly"], after)
    report = run.job(
        "storage.asset.recreate",
        {**plan, "expected_state": after["expected_state"], "store": str(spare)},
    )
    check(len(report["completed_derivations"]) == 1, report)
    run.job("storage.asset.verify", {**plan, "all_replicas": False})
    return {"recreated": 1}


@stage
def recover(run: Run) -> dict[str, Any]:
    """Settle an interrupted ingest, and refuse to replay one whose bytes are gone."""
    operation = uuid4()
    with run.alone() as library, suppress(Exception):
        # It names a Store which does not exist, so it stays pending.
        library.storage.store_bytes(
            b"gone", original_name="x.epub", store=uuid4(), operation_id=operation
        )
    run.job("storage.recovery.recover-pending", {"operation_id": str(operation)})
    listed = run.core.query("storage.recovery.list", {"limit": 10_000})["operations"]
    states = {entry["operation_id"]: entry["state"] for entry in listed}
    check(states[str(operation)] == "failed", states[str(operation)])
    run.job(
        "storage.recovery.retry-ingest",
        {"operation_id": str(operation)},
        state="failed",
    )
    return {"recovered": 1}


@stage
def evacuate(run: Run) -> dict[str, Any]:
    """Move everything out of the spare Store."""
    run.job(
        "storage.store.evacuate.apply",
        {
            "store": run.store("Spare")["store_id"],
            "destination_store": run.store("Managed")["store_id"],
        },
    )
    left = [
        row
        for row in run.copies("Spare")
        if row["asset_replica_presence_status"] in ("present", "verified")
    ]
    check(not left, f"{len(left)} files are still there")
    return {"left": 0}


@stage
def repair(run: Run) -> dict[str, Any]:
    """Have a file which lacks a backup given one."""
    asset = run.copies("Managed")[3]["asset_replica_digital_asset_id"]
    run.job("storage.repair.apply", {"asset_id": asset, "max_actions": 100})
    made = run.copies("Spare", asset_replica_digital_asset_id=asset)
    check(len(made) == 1 and _on_disk(run, made[0]).is_file(), "There is no backup")
    return {"backups": 1}


def _archive(path: Path) -> dict[str, bytes]:
    from LiuXin_alpha.storage.store_backend_plugins.squashfs_readonly.squashfs_readonly_storage_backend import (
        SquashfsReadOnlyStorageBackend,
    )

    store = SquashfsReadOnlyStorageBackend(url=str(path), name="check")
    return {place.key: store.read_bytes(place) for place in store.iter_locations()}


@stage
def archive(run: Run) -> dict[str, Any]:
    """Back books up into squashfs archives, once from a request and once from a plan."""
    tool("mksquashfs")
    files = sorted(run.originals.rglob("*.epub"))[:500]
    expected = {f"books/{number:04}.epub": path for number, path in enumerate(files)}

    def plan(name: str) -> dict[str, Any]:
        return {
            "workflow_name": name,
            "workflow_kind": "squashfs_pack",
            "output_target": str(run.work / f"{name}.sqsh"),
            "staging_target": str(run.work / f"{name}-stage"),
            "sources": [
                {
                    "source_kind": "local_path",
                    "source_identifier": str(path),
                    "archive_path": key,
                    "expected_size": path.stat().st_size,
                    "expected_digest": {
                        "algorithm": "sha256",
                        "value": hashlib.sha256(path.read_bytes()).hexdigest(),
                    },
                }
                for key, path in expected.items()
            ],
        }

    run.job("backup.squashfs.start", {"workflow_spec": plan("once")})
    saved = run.core.command("backup.workflow.save", {"workflow_spec": plan("nightly")})
    result = run.job("backup.workflow.start", {"workflow_id": saved["workflow_id"]})
    check(result["registered_output"], result)
    for name in ("once", "nightly"):
        contents = _archive(run.work / f"{name}.sqsh")
        check(contents.keys() == expected.keys(), f"{name} has the wrong files")
        for key in list(expected)[::50]:
            check(contents[key] == expected[key].read_bytes(), f"{name}: {key} differs")
    return {"files": len(files)}


@stage
def publish(run: Run) -> dict[str, Any]:
    """Publish older file rows as locked squashfs Stores, both ways."""
    tool("mksquashfs")
    legacy = run.work / "legacy"
    legacy.mkdir()
    for number in range(20):
        (legacy / f"{number}.epub").write_bytes(b"%d" % number * 1000)
    with run.alone() as library:
        library.storage.add_store("Legacy", "filesystem", legacy, read_only=False)
        store = run.store("Legacy")["store_id"]
        macros = library.db.macros
        macros.update_row("stores", store, {"store_root_uri": str(legacy)})
        files = [
            macros.insert_row(
                "files",
                {
                    "file_store_id": store,
                    "file_storage_key": f"{number}.epub",
                    "file_name": f"{number}.epub",
                },
            )
            for number in range(20)
        ]
        run.core.services.reconcile({"source": "end-to-end"})
    report = run.job(
        "backup.squashfs.publish-files.start",
        {
            "file_ids": files,
            "archive": str(run.work / "pack.sqsh"),
            "store_name": "Pack",
        },
    )
    check(report["verified_files"] == len(files) and not report["errors"], report)
    with run.alone() as library:
        opened = library.ensure_open_squashfs_store(
            archive_path=run.work / "second.sqsh", store_name="Second pack"
        )
        library.designate_files_for_squashfs_store(
            store_id=int(opened["store_id"]), designations=files
        )
    report = run.job(
        "backup.squashfs.publish-store.start", {"store_id": int(opened["store_id"])}
    )
    check(report["verified_files"] == len(files) and not report["errors"], report)
    check(len(run.copies("Pack")) == len(files), "The pack has no Replicas")
    return {"files": 2 * len(files)}


@stage
def database(run: Run) -> dict[str, Any]:
    """Back up, tidy and migrate the catalogue."""
    copy = run.work / "catalogue-backup.sqlite"
    run.job("database.backup", {"output_path": str(copy), "verify": True})
    check(copy.stat().st_size > 0, "The backup is empty")
    run.job("database.vacuum")
    run.job("database.migrations.apply")
    return {"mib": round(copy.stat().st_size / 1024**2, 1)}


@stage
def lose_website(run: Run) -> dict[str, Any]:
    """Take the website away, and check that every file we hold can still be audited."""
    for site in run.sites:
        site.stop()
    report = run.job("storage.audit.start", {"limit": 1000})
    check(report["checked"] == min(report["total_replicas"], 1000) > 0, report)
    check(report["unhealthy"] == 0, [r for r in report["results"] if not r["healthy"]])
    return {"checked": report["checked"]}


@stage
def reopen(run: Run) -> dict[str, Any]:
    """Close Core, open the library again, and find everything still there."""
    tables = ("works", "digital_assets", "asset_replicas", "stores", "files")
    before = {table: len(run.rows(table)) for table in tables}
    run.close()
    started = time.perf_counter()
    run.open()
    opening = time.perf_counter() - started
    check({table: len(run.rows(table)) for table in tables} == before, before)
    problems = run.core.query("storage.recovery.list", {"state": "started"})
    check(problems["total"] == 0, problems)
    return {**before, "open_s": round(opening, 2)}


# These work on a catalogue whose books have no files.
ON_A_LIBRARY = (
    "build",
    "create",
    "sync",
    "sync-again",
    "import-folder",
    "metadata",
    "browse",
    "convert",
    "online-metadata",
    "add-source",
    "database",
    "reopen",
)


def offered(run: Run) -> set[str]:
    """List every kind of job this Core accepts."""
    from LiuXin_alpha.core.workflow_operations import handlers

    commands = run.core._command_handlers
    return (
        {name for name in commands if name.endswith(".start")}
        | set(handlers())
        | {"ingest.metadata.plan"}
    )


def _memory() -> float | None:
    try:
        import psutil
    except ImportError:
        return None
    return round(psutil.Process().memory_info().rss / 1024**2, 0)


def say(text: str) -> None:
    """Tell whoever is watching; what LiuXin itself prints goes to a file instead."""
    print(text, file=sys.__stdout__, flush=True)


def run_stage(run: Run, name: str, reader: Reader) -> dict[str, Any]:
    """Run one stage, and say what happened and how long everything took."""
    first, refused = len(reader.waits), len(reader.errors)
    entry: dict[str, Any] = {"stage": name, "status": "passed"}
    sampler = Sampler() if run.options.profile else None
    started = time.perf_counter()
    try:
        if sampler is None:
            entry["facts"] = STAGES[name](run) or {}
        else:
            with sampler:
                entry["facts"] = STAGES[name](run) or {}
    except Unavailable as error:
        entry.update(status="unavailable", error=str(error))
    except Exception as error:
        entry.update(
            status="failed",
            error=f"{type(error).__name__}: {error}",
            trace=traceback.format_exc()[-6000:],
        )
    entry["seconds"] = round(time.perf_counter() - started, 2)
    entry["reader"] = _spread(reader.waits[first:])
    if len(reader.errors) > refused:
        entry["reader_errors"] = sorted(set(reader.errors[refused:]))[:5]
        if entry["status"] == "passed":
            entry.update(status="failed", error="A reader was refused")
    entry["memory_mib"] = _memory()
    if sampler is not None:
        sampler.write(run.reports / f"profile-{name}.txt")
    facts = " ".join(f"{key}={value}" for key, value in entry.get("facts", {}).items())
    waited = " ".join(f"{key}={value}" for key, value in entry["reader"].items())
    say(
        f"{entry['status'].upper():11} {name:18} {entry['seconds']:8.1f}s  {facts}"
        + (f"  | reader {waited}" if waited else "")
        + (f"\n            {entry['error'][:1500]}" if "error" in entry else "")
    )
    return entry


def main() -> int:
    """Run the stages and return nonzero unless every one passed."""
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--books", type=int, default=200)
    parser.add_argument("--kib", type=int, default=16, help="typical size of a book")
    parser.add_argument(
        "--books-with-metadata", type=int, default=10**9, help="stop writing Works here"
    )
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument(
        "--work", type=Path, help="new or empty folder; kept afterwards"
    )
    parser.add_argument(
        "--reports",
        type=Path,
        help="new or empty report folder; defaults to managed evidence or --work",
    )
    parser.add_argument(
        "--library",
        type=Path,
        help="start from a copy of this catalogue, such as one made by "
        "build_large_library.py; stages which need its files are left out",
    )
    parser.add_argument("--only", help="comma-separated stages")
    parser.add_argument("--skip", default="", help="comma-separated stages")
    parser.add_argument(
        "--may-be-unavailable",
        default="",
        help="comma-separated stages which may lack a program they need",
    )
    parser.add_argument("--profile", action="store_true")
    parser.add_argument("--job-timeout", type=float, default=7200.0)
    options = parser.parse_args()
    if options.books < 50:
        parser.error("--books must be at least 50")
    chosen = (options.only or "", options.skip, options.may_be_unavailable)
    unknown = set(",".join(chosen).split(",")) - {"", *STAGES}
    if unknown:
        parser.error(f"no such stage: {', '.join(sorted(unknown))}")
    if options.work is None and not os.environ.get("LIUXIN_TEST_RUN_ID"):
        parser.error("Default work requires the supervised script entry point")
    work = options.work or Path(tempfile.mkdtemp(prefix="liuxin-end-to-end-"))
    work.mkdir(parents=True, exist_ok=True)
    if any(work.iterdir()):
        parser.error(f"{work} is not empty")
    reports = options.reports or options.work
    if reports is None:
        from liuxin_testing.ownership import root_path

        reports = (
            root_path() / "evidence" / os.environ["LIUXIN_TEST_RUN_ID"] / work.name
        )
    reports.mkdir(parents=True, exist_ok=True)
    if reports != work and any(reports.iterdir()):
        parser.error(f"{reports} is not empty")

    # Home, cache and configuration belong to this run, never to whoever runs it.
    for name in ("LIUXIN_HOME", "LIUXIN_CONFIG_DIR", "LIUXIN_CACHE_DIR"):
        os.environ.setdefault(name, str(work / "home"))
    with (
        (reports / "output.txt").open(
            "w", encoding="utf-8", errors="replace"
        ) as output,
        redirect_stdout(output),
        redirect_stderr(output),
    ):
        return run_stages(options, work, reports)


def run_stages(
    options: argparse.Namespace, work: Path, reports: Path | None = None
) -> int:
    """Run the chosen stages in order, then report."""
    names = options.only.split(",") if options.only else list(STAGES)
    names = [name for name in names if name not in options.skip.split(",")]
    if options.library is not None and not options.only:
        names = [name for name in names if name in ON_A_LIBRARY]
    say(f"{platform.platform()}, Python {platform.python_version()}, in {work}")
    run = Run(options, work, reports)
    reader = Reader(lambda: run.core)
    entries = []
    try:
        reader.start()
        for name in names:
            entries.append(run_stage(run, name, reader))
            if run.core is None and name != "build":
                say("There is no Core to carry on with.")
                break
        missed = offered(run) - run.used if run.core is not None else set()
    finally:
        with ExitStack() as cleanup:
            cleanup.callback(run.close)
            for site in run.sites:
                cleanup.callback(site.stop)
            cleanup.callback(reader.stop)

    excused = options.may_be_unavailable.split(",")
    passed = all(
        entry["status"] == "passed"
        or (entry["status"] == "unavailable" and entry["stage"] in excused)
        for entry in entries
    )
    whole = not (options.only or options.skip or options.library)
    if whole and missed and all(entry["status"] == "passed" for entry in entries):
        say(f"No stage used: {', '.join(sorted(missed))}")
        passed = False
    report = {
        "passed": passed,
        "platform": platform.platform(),
        "python": platform.python_version(),
        "books": options.books,
        "kib": options.kib,
        "seed": options.seed,
        "unused_jobs": sorted(missed),
        "stages": entries,
    }
    (run.reports / "report.json").write_text(json.dumps(report, indent=2, default=str))
    say(f"{'PASSED' if passed else 'FAILED'}; report in {run.reports / 'report.json'}")
    return 0 if passed else 1


if __name__ == "__main__":
    from liuxin_testing import supervised_main

    raise SystemExit(supervised_main(main, __file__))
