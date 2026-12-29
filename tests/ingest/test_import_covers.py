"""
Save the covers found inside imported books, in the Store that the library's setting names.

Each test runs Core with its jobs, as an import does: plan a Store's books, apply the plan,
then ask Core for the covers.

Example:
    python -m pytest -q tests/ingest/test_import_covers.py
"""

from __future__ import annotations

import base64
import struct
import time
import zlib
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from shutil import copyfile
from typing import Any
from uuid import uuid4

import pytest

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.ingest.embedded_metadata.covers import (
    CoverNotStored,
    WaitingCovers,
    book_cover,
    cover_choice,
    image_extension,
)
from LiuXin_alpha.storage.api.storage_manager_api import ReplicaMode
from LiuXin_alpha.surfaces.terminal.commands.settings import SettingsCommand
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.support.embedded_metadata_books import epub_bytes


def png(shade: int) -> bytes:
    """Make a tiny grey picture."""

    def part(name: bytes, content: bytes) -> bytes:
        check = zlib.crc32(name + content)
        return struct.pack(">I", len(content)) + name + content + struct.pack(">I", check)

    header = struct.pack(">IIBBBBB", 1, 1, 8, 0, 0, 0, 0)
    pixels = zlib.compress(bytes([0, shade]))
    return (
        b"\x89PNG\r\n\x1a\n"
        + part(b"IHDR", header)
        + part(b"IDAT", pixels)
        + part(b"IEND", b"")
    )


EMMA, SUSAN = png(10), png(200)


class Library:
    """Drive one Core, with a shelf of books and a Store to write to."""

    def __init__(self, core: Any, root: Path) -> None:
        self.core = core
        self.root = root

    def query(self, name: str, **payload: Any) -> Any:
        return self.core.execute_query(CoreQuery(name, payload)).result

    def command(self, name: str, **payload: Any) -> Any:
        return self.core.execute_command(CoreCommand(name, payload)).result

    def ended(self, name: str, **payload: Any) -> dict[str, Any]:
        """Run a job to its end, and tell how it went."""
        identity = uuid4().hex
        command = CoreCommand(name, payload, command_id=identity)
        job = self.core.execute_command(command).result.get("job_id")
        deadline = time.monotonic() + 60
        while job is None and time.monotonic() < deadline:
            time.sleep(0.05)
            job = self.query("commands.outcome", command_id=identity).get("job_id")
        return dict(self.query("jobs.result", job_id=job, timeout_s=60)["execution"])

    def job(self, name: str, **payload: Any) -> dict[str, Any]:
        """Run a job which must succeed, and give its result."""
        ended = self.ended(name, **payload)
        assert ended["ok"], "\n".join(f"{key}: {value}" for key, value in ended.items())
        return dict(ended["result"])

    def store(self, name: str, *, writable: bool) -> int:
        """Add a Store on a folder of its own name."""
        folder = self.root / name
        folder.mkdir(exist_ok=True)
        added = self.core.library.storage.add_store(
            name,
            "filesystem",
            folder,
            read_only=not writable,
            modes=(ReplicaMode.UNMANAGED, *((ReplicaMode.ACTIVE,) if writable else ())),
        )
        rows = self.core.database.search("stores", "store_uuid", str(added.store_uuid))
        return int(rows[0]["store_id"])

    def shelve(self, store: str, books: dict[str, bytes]) -> None:
        """Put books in a Store's folder, and register them."""
        manager = self.core.library.storage
        [found] = [
            item for item in manager.iter_store_configurations() if item.store_name == store
        ]
        for name, content in books.items():
            path = self.root / store / name / f"{name}.epub"
            path.parent.mkdir(parents=True)
            path.write_bytes(content)
            manager.adopt_location(
                manager.get_store(found.store_uuid).location(f"{name}/{name}.epub")
            )

    def add_books(self, store_id: int, *, job: bool = True) -> dict[str, Any]:
        """Plan a Store's books and add them."""
        plan = self.job("ingest.metadata.plan", store_id=store_id)["report_path"]
        if job:
            return self.job("ingest.metadata.apply.start", plan_path=plan)
        return dict(self.command("ingest.metadata.apply", plan_path=plan))

    def covers(self) -> dict[str, list[tuple[str, bytes]]]:
        """Give each Work's covers: the Store each is in, and its bytes."""
        names = {
            int(row["store_id"]): str(row["store_name"])
            for row in self.core.database.macros.get_rows("stores")
        }
        found = {}
        for work in self.core.database.macros.get_rows("works"):
            listed = self.query("acquisition.cover", work_id=int(work["work_id"]))
            found[str(work["work_title"])] = [
                (
                    names[item["resolution"]["store_id"]],
                    _content(self.query("acquisition.read", kind="image", id=item["id"])),
                )
                for item in listed["covers"]
            ]
        return found

    def waiting(self) -> list[Path]:
        folder = self.root / "ingest-plans" / "covers"
        return sorted(folder.iterdir()) if folder.exists() else []


def _content(answer: Any) -> bytes:
    content = answer["content"]
    return content if isinstance(content, bytes) else base64.b64decode(content["base64"])


@pytest.fixture
def opened(metadata_template: Path, tmp_path: Path) -> Callable[[], Any]:
    """Open the library, as often as a test likes."""
    path = tmp_path / "library.sqlite"
    copyfile(metadata_template, path)

    @contextmanager
    def open_library() -> Iterator[Library]:
        with create_core(
            database_path=str(path), db_type="SQLite", enable_maintenance=False
        ) as core:
            yield Library(core, tmp_path)

    return open_library


@pytest.mark.parametrize("job", [True, False], ids=["job", "command"])
def test_a_cover_is_saved_beside_its_book(opened: Any, job: bool) -> None:
    with opened() as library:
        shelf = library.store("Shelf", writable=True)
        library.shelve(
            "Shelf",
            {
                "Emma": epub_bytes("Emma", ["Jane Austen"], cover=EMMA),
                "Plain": epub_bytes("Plain", ["Nobody"]),
            },
        )
        report = library.add_books(shelf, job=job)
        assert report["summary"]["outcomes"] == {"created": 2}
        assert report["summary"]["covers_saved"] == 1
        assert not report["summary"]["not_stored"]
        assert library.covers() == {"Emma": [("Shelf", EMMA)], "Plain": []}
        assert not library.waiting(), "a saved cover is no longer kept beside the plan"
        [image] = library.core.database.macros.get_rows("images")
        assert image["image_mime_type"] == "image/png", "whatever its name in the book"
        [work] = [
            row
            for row in library.core.database.macros.get_rows("works")
            if row["work_title"] == "Emma"
        ]
        formats = library.query("acquisition.formats", work_id=work["work_id"])
        assert [item["extension"] for item in formats["formats"]] == ["epub"]


def test_a_read_only_shelf_uses_the_default_store(opened: Any) -> None:
    with opened() as library:
        library.store("Pictures", writable=True)
        shelf = library.store("Shelf", writable=False)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        library.add_books(shelf)
        assert library.covers() == {"Emma": [("Pictures", EMMA)]}
        assert [path.name for path in (library.root / "Shelf").iterdir()] == ["Emma"]


def test_when_the_default_is_read_only_too_the_one_writable_store_is_used(
    opened: Any,
) -> None:
    with opened() as library:
        shelf = library.store("Shelf", writable=False)  # The first Store is the default.
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        plan = library.job("ingest.metadata.plan", store_id=shelf)["report_path"]
        library.store("Pictures", writable=True)
        library.job("ingest.metadata.apply.start", plan_path=plan)
        assert library.covers() == {"Emma": [("Pictures", EMMA)]}


@pytest.mark.parametrize(
    ("others", "reason"),
    [
        ((), "every Store is read-only"),
        (("One", "Two"), "several Stores could take it; choose one with cover_store"),
    ],
)
def test_a_book_is_added_even_when_no_store_can_take_its_cover(
    opened: Any, others: tuple[str, ...], reason: str
) -> None:
    with opened() as library:
        shelf = library.store("Shelf", writable=False)
        for name in others:
            library.store(name, writable=True)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        report = library.add_books(shelf, job=False)
        assert report["summary"]["outcomes"] == {"created": 1}
        assert report["summary"]["not_stored"] == {"cover": 1}
        assert report["books_sample"][0]["not_stored"] == [
            f"cover: png, {len(EMMA)} bytes; {reason}"
        ]
        assert library.covers() == {"Emma": []}
        assert len(library.waiting()) == 1, "it can still be saved later"


@pytest.mark.parametrize(
    ("setting", "place"),
    [("default", "First"), ("pictures", "Pictures"), ("off", None), ("Book", "Shelf")],
)
def test_the_setting_chooses_the_store(opened: Any, setting: str, place: str) -> None:
    with opened() as library:
        library.store("First", writable=True)
        library.store("Pictures", writable=True)
        shelf = library.store("Shelf", writable=True)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        library.command("preferences.set", key="cover_store", value=setting)
    with opened() as library:  # The setting stays with the library.
        report = library.add_books(shelf)
        assert library.covers() == {"Emma": [(place, EMMA)] if place else []}
        assert not report["summary"]["not_stored"]
        assert not library.waiting()


def test_core_refuses_a_setting_that_it_could_not_use(opened: Any) -> None:
    with opened() as library:
        library.store("Shelf", writable=True)
        for value in ("Attic", "", None, 3):
            with pytest.raises(CoreHandlerError, match="cover_store"):
                library.command("preferences.set", key="cover_store", value=value)
        assert not library.query("preferences.get", key="cover_store")["exists"]
        library.command("preferences.set", key="theme", value=3)


def test_books_with_the_same_cover_share_one_file(opened: Any) -> None:
    with opened() as library:
        shelf = library.store("Shelf", writable=True)
        for names in (("Emma", "Susan"), ("Later",)):
            library.shelve(
                "Shelf", {name: epub_bytes(name, cover=EMMA) for name in names}
            )
            library.add_books(shelf)
        saved = [("Shelf", EMMA)]
        assert library.covers() == {"Emma": saved, "Susan": saved, "Later": saved}
        assert len(library.core.database.macros.get_rows("images")) == 1


def test_a_cover_is_found_after_its_file_has_moved(opened: Any) -> None:
    with opened() as library:
        shelf = library.store("Shelf", writable=True)
        library.store("Archive", writable=True)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        library.add_books(shelf)
        manager = library.core.library.storage
        [image] = library.core.database.macros.get_rows("images")
        [asset] = library.core.database.search(
            "digital_assets", "digital_asset_hash_sha256", image["image_hash_sha256"]
        )
        [archive] = [
            item.store_uuid
            for item in manager.iter_store_configurations()
            if item.store_name == "Archive"
        ]
        asset_id = int(asset["digital_asset_id"])
        manager.replicate_digital_asset(asset_id, destination_store_ref=archive)
        library.core.database.macros.update_row(
            "asset_replicas",
            next(
                row["asset_replica_id"]
                for row in library.core.database.macros.get_rows(
                    "asset_replicas", where={"asset_replica_digital_asset_id": asset_id}
                )
                if row["asset_replica_store_id"] == shelf
            ),
            {"asset_replica_presence_status": "missing"},
        )
        assert library.covers() == {"Emma": [("Archive", EMMA)]}


def test_a_failed_book_leaves_its_cover_for_another_try(
    opened: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    from LiuXin_alpha.ingest.embedded_metadata import applying

    with opened() as library:
        shelf = library.store("Shelf", writable=True)
        library.shelve(
            "Shelf",
            {
                "Emma": epub_bytes("Emma", cover=EMMA),
                "Susan": epub_bytes("Susan", cover=SUSAN),
            },
        )
        plan = library.job("ingest.metadata.plan", store_id=shelf)["report_path"]
        attach = applying.attach
        monkeypatch.setattr(applying, "attach", lambda *_: 1 / 0)
        failed = library.command("ingest.metadata.apply", plan_path=plan)
        assert failed["summary"]["outcomes"] == {"failed": 2}
        assert not library.core.database.macros.get_rows("images")
        monkeypatch.setattr(applying, "attach", attach)
        library.job("ingest.metadata.apply.start", plan_path=plan)
        assert library.covers() == {
            "Emma": [("Shelf", EMMA)],
            "Susan": [("Shelf", SUSAN)],
        }


def test_the_terminal_shows_and_changes_the_setting(opened: Any) -> None:
    class Host:
        def __init__(self, library: Library) -> None:
            self.library = library
            self.lines: list[str] = []

        def emit(self, line: str) -> None:
            self.lines.append(line)

        def execute_core_query(self, name: str, payload: dict[str, Any]) -> Any:
            return self.library.query(name, **payload)

        def execute_core_command(self, name: str, payload: dict[str, Any]) -> Any:
            return self.library.command(name, **payload)

    with opened() as library:
        library.store("My pictures", writable=True)

        def first_line(*words: str) -> str:
            host = Host(library)
            assert SettingsCommand().execute(host, list(words))
            return host.lines[0]

        assert first_line() == "cover_store = book (not set)"
        assert first_line("cover_store", "OFF") == "cover_store = off"
        assert first_line("cover_store", "My", "pictures") == "cover_store = My pictures"
        assert first_line("cover_store", "--reset") == "cover_store = book (not set)"
        assert first_line("colour").startswith("No setting is called 'colour'")


def test_waiting_covers_are_named_by_what_they_hold(tmp_path: Path) -> None:
    waiting = WaitingCovers(tmp_path / "covers")
    assert waiting.keep(b"not a picture") is None
    emma, susan = waiting.keep(EMMA), waiting.keep(SUSAN)
    assert emma and susan
    assert waiting.read(emma) == EMMA
    other = WaitingCovers(waiting.folder)  # Another plan, which uses neither.
    other.keep(EMMA)
    other.keep_only([])
    assert waiting.read(emma) == EMMA, "another plan's cover must stay"
    waiting.keep_only([emma])
    with pytest.raises(CoverNotStored, match="no longer waiting"):
        waiting.read(susan)
    (waiting.folder / emma).write_bytes(SUSAN)
    with pytest.raises(CoverNotStored, match="changed"):
        waiting.read(emma)
    with pytest.raises(CoverNotStored, match="which cover"):
        waiting.read("../library.sqlite")


def test_choosing_a_cover() -> None:
    first, second = {"bytes": 1}, {"bytes": 2}
    formats = [
        {"file": {"file_id": 1}, "cover": None},
        {"file": {"file_id": 2}, "cover": first},
        {"file": {"file_id": 3}, "cover": second},
    ]
    assert book_cover({"formats": formats}) == (first, 2)
    assert book_cover({"formats": formats[:1]}) is None
    assert cover_choice({"cover_store": "  "}) == "book"
    assert cover_choice({"cover_store": " My Store "}) == "My Store"
    assert image_extension(EMMA) == "png"


def test_opening_does_not_read_how_every_cover_was_stored(
    opened: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Each stored cover leaves a record, and opening looks only for unfinished ones."""
    with opened() as library:
        shelf = library.store("Shelf", writable=True)
        library.shelve("Shelf", {"Emma": epub_bytes("Emma", cover=EMMA)})
        library.add_books(shelf)
        macros = type(library.core.database.macros)
    get_rows, read = macros.get_rows, []

    def note(self: Any, table: str, **options: Any) -> Any:
        rows = get_rows(self, table, **options)
        if table == "storage_ingest_operations":
            read.extend(rows)
        return rows

    monkeypatch.setattr(macros, "get_rows", note)
    with opened() as library:
        assert library.core.library.storage.recover_pending_ingests() == ()
        assert not read
        kept = library.core.database.macros.get_rows("storage_ingest_operations")
        assert {row["storage_ingest_operation_state"] for row in kept} == {"committed"}
