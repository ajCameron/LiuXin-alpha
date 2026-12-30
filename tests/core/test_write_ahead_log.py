"""
Check that a SQLite library has a write-ahead log while it is changed, and is one file after.

An edit must not wait for somebody who is reading, nothing finished may be lost by a crash or
a repair, and a library which can't have a log must work as before.

Example:
    python -m pytest -q tests/core/test_write_ahead_log.py
"""

from __future__ import annotations

import multiprocessing
import os
import sqlite3
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core import ownership
from LiuXin_alpha.core.errors import CoreHandlerError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.databases import write_ahead_log
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.surfaces.terminal.browser import TextDatabaseBrowser
from LiuXin_alpha.surfaces.terminal.commands import db as unlocking

Opener = Callable[..., Any]


@pytest.fixture(params=["SQLite", "SQLite_apsw"])
def opened(request: Any, tmp_path: Path) -> Opener:
    """Open one library, as often as a test likes."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")

    def open_library(**options: Any) -> Any:
        return create_core(
            database_path=str(tmp_path / "library.sqlite"),
            db_type=request.param,
            create=not (tmp_path / "library.sqlite").exists(),
            durable_job_path=str(tmp_path / "jobs"),
            **options,
        )

    return open_library


def _files(folder: Path) -> set[str]:
    """Name the library's own files."""
    names = {path.name for path in folder.glob("library.sqlite*")}
    return {name.removeprefix("library.sqlite") for name in names} - {".core.lock"}


def _mode(core: Any) -> str:
    return str(list(core.database.driver.conn.execute("PRAGMA journal_mode"))[0][0])


def _titles(core: Any) -> set[str]:
    page = core.query("browse.works", {"limit": 50})
    return {record["title"] for record in page["records"]}


def _add(core: Any, title: str) -> None:
    core.command("metadata.create", {"level": "work", "data": {"title": title}})


def test_a_log_while_editing_and_one_file_when_closed(
    opened: Opener, tmp_path: Path
) -> None:
    """The first opening, which creates the library, is no exception."""
    for title in ("Emma", "Persuasion"):
        with opened() as core:
            assert _mode(core) == "delete"
            _add(core, title)
            assert _mode(core) == "wal"
            assert _files(tmp_path) == {"", "-wal", "-shm"}
        assert _files(tmp_path) == {""}
        with sqlite3.connect(tmp_path / "library.sqlite") as plain:
            assert plain.execute("PRAGMA journal_mode").fetchone() == ("delete",)
        plain.close()
    with opened() as core:
        assert _titles(core) == {"Emma", "Persuasion"}


def test_browsing_leaves_the_file_as_it_was(opened: Opener, tmp_path: Path) -> None:
    """Backup programs would otherwise copy a large library each time it is looked at."""
    path = tmp_path / "library.sqlite"
    with opened() as core:
        _add(core, "Emma")
    with opened(cache_type="schema_backed") as core:
        core.query("health")  # The first opening after creation may finish setting up.
    before, changed = path.read_bytes(), path.stat().st_mtime_ns
    with opened(cache_type="schema_backed") as core:
        assert _titles(core) == {"Emma"}
        assert core.query("metadata.search", {"query": "emma"})
    assert path.read_bytes() == before
    assert path.stat().st_mtime_ns == changed


def test_somebody_reading_only_puts_it_off(
    opened: Opener, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The edit works with the usual journal, and a later one gets the log."""
    monkeypatch.setattr(ownership, "LOG_RETRY_SECONDS", 0.0)
    with opened() as core:
        reader = core.database.driver.get_connection()
        try:
            reader.execute("BEGIN")
            assert list(reader.execute("SELECT count(*) FROM works"))
            started = time.monotonic()
            ownership.prepare_to_write(core)
            assert time.monotonic() - started < 2
            assert _mode(core) == "delete"
            reader.execute("ROLLBACK")
        finally:
            reader.close()
        _add(core, "Emma")
        assert _mode(core) == "wal"
        assert _titles(core) == {"Emma"}


def test_an_edit_does_not_wait_for_a_reader(opened: Opener, tmp_path: Path) -> None:
    """It used to wait for five seconds and then fail. The reader sees one version."""
    with opened() as core:
        _add(core, "Emma")
        driver = core.database.driver
        reader = driver.get_connection()
        count = "SELECT count(*) FROM works WHERE work_id > 0"
        try:
            reader.execute("BEGIN")
            assert list(reader.execute(count))[0][0] == 1
            started = time.monotonic()
            _add(core, "Persuasion")
            assert time.monotonic() - started < 2
            assert list(reader.execute(count))[0][0] == 1
            reader.execute("ROLLBACK")
            assert list(reader.execute(count))[0][0] == 2
        finally:
            reader.close()
    assert _files(tmp_path) == {""}


def _edit_and_die(path: str, db_type: str, jobs: str) -> None:
    core = create_core(database_path=path, db_type=db_type, durable_job_path=jobs)
    _add(core, "Persuasion")
    os._exit(1)


@pytest.mark.parametrize("repair", ["none", "unlock", "clear"])
def test_a_crash_loses_nothing_finished(
    opened: Opener, tmp_path: Path, repair: str
) -> None:
    """Nor does the terminal's repair, which could move the log away with edits in it."""
    with opened() as core:
        _add(core, "Emma")
        db_type = core.database.type
    path = tmp_path / "library.sqlite"
    child = multiprocessing.get_context("spawn").Process(
        target=_edit_and_die, args=(str(path), str(db_type), str(tmp_path / "jobs"))
    )
    child.start()
    child.join(120)
    assert child.exitcode == 1
    assert (tmp_path / "library.sqlite-wal").stat().st_size > 0

    if repair != "none":
        flags = ["--clear-sidecars"] if repair == "clear" else []
        assert unlocking.DbUnlockCommand().execute(_Screen(path), flags)  # type: ignore[arg-type]

    with opened() as core:
        assert _titles(core) == {"Emma", "Persuasion"}
    assert not (tmp_path / "library.sqlite-wal").exists()


class _Screen:
    """Stand in for a terminal beside a library which nobody has open."""

    def __init__(self, path: Path) -> None:
        self.database_path = str(path)

    def emit(self, _text: str = "") -> None:
        pass


def test_a_log_with_edits_in_it_is_not_moved_away(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """If it can't be merged, the library is left as it is."""
    path = tmp_path / "library.sqlite"
    writer = sqlite3.connect(path, isolation_level=None)
    writer.execute("PRAGMA journal_mode = WAL")
    writer.execute("CREATE TABLE works (title)")
    monkeypatch.setattr(unlocking, "_run_recovery_pragmas", lambda *a, **k: {})
    try:
        with pytest.raises(ValueError, match="holds edits"):
            unlocking.DbUnlockCommand().execute(_Screen(path), ["--clear-sidecars"])  # type: ignore[arg-type]
        assert (tmp_path / "library.sqlite-wal").stat().st_size > 0
    finally:
        writer.close()


def test_it_can_be_turned_off(opened: Opener) -> None:
    """The setting is read once each time the library is opened."""
    with opened() as core:
        with pytest.raises(CoreHandlerError, match="auto or off"):
            core.command("preferences.set", {"key": "write_ahead_log", "value": "yes"})
        core.command("preferences.set", {"key": "write_ahead_log", "value": "OFF"})
        assert _mode(core) == "wal"
    with opened() as core:
        core.command("preferences.set", {"key": "write_ahead_log", "value": "auto"})
        assert _mode(core) == "delete"
    with opened() as core:
        _add(core, "Emma")
        assert _mode(core) == "wal"


def test_a_network_drive_gets_no_log(
    opened: Opener, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Even a library which came there with one goes back to its usual journal."""
    with opened() as core:
        _add(core, "Emma")
    with sqlite3.connect(tmp_path / "library.sqlite") as plain:
        plain.execute("PRAGMA journal_mode = WAL")
    plain.close()
    monkeypatch.setattr(write_ahead_log, "drive_allows_log", lambda path: False)
    with opened() as core:
        assert _mode(core) == "delete"
        _add(core, "Persuasion")
        assert _mode(core) == "delete"
        assert _titles(core) == {"Emma", "Persuasion"}


def _read_on(path: str, reading: Any, done: Any) -> None:
    """Read in another program. Two SQLites in one process would not see each other."""
    connection = sqlite3.connect(path)
    connection.execute("BEGIN")
    assert connection.execute("SELECT count(*) FROM works").fetchone()[0] >= 1
    reading.set()
    assert done.wait(60)
    connection.close()


def test_somebody_else_may_still_have_it_open(opened: Opener, tmp_path: Path) -> None:
    """Closing doesn't fail or take their log away, and the next Core tidies up."""
    with opened() as core:
        _add(core, "Emma")
        context = multiprocessing.get_context("spawn")
        reading, done = context.Event(), context.Event()
        path = str(tmp_path / "library.sqlite")
        other = context.Process(target=_read_on, args=(path, reading, done))
        other.start()
        assert reading.wait(60)
    assert "-wal" in _files(tmp_path)
    done.set()
    other.join(60)
    assert other.exitcode == 0
    with opened() as core:
        assert _titles(core) == {"Emma"}
    assert _files(tmp_path) == {""}


def test_a_core_around_your_own_database_leaves_its_journal_alone(
    tmp_path: Path,
) -> None:
    """Whoever opened the library closes it."""
    path = tmp_path / "library.sqlite"
    with Database(
        metadata={"database_path": str(path)},
        db_type="SQLite",
        create=True,
        backup=False,
    ) as database:
        shell = TextDatabaseBrowser(database)
        try:
            assert shell.execute_line("tables")
            assert database.driver.conn.execute("PRAGMA journal_mode").fetchone() == (
                "delete",
            )
        finally:
            shell.shutdown(reason="test_complete")


def test_the_cache_keeps_what_it_read(opened: Opener) -> None:
    """
    A page is read in a snapshot. With a log the cache used to forget everything after each
    one, so searches were done again.
    """
    with opened(cache_type="schema_backed") as core:
        _add(core, "Emma")
        assert _mode(core) == "wal"
        core.query("metadata.search", {"query": "emma"})
        generation = core.services.cache.generation
        for _ in range(3):
            core.query("browse.works", {"limit": 5})
        assert core.services.cache.generation == generation
        assert _titles(core) == {"Emma"}
        _add(core, "Persuasion")
        assert core.services.cache.generation > generation
        assert _titles(core) == {"Emma", "Persuasion"}


@pytest.mark.parametrize(
    ("kind", "allowed"),
    [
        ("ext4", True),
        ("btrfs", True),
        ("fuseblk", True),
        ("overlay", True),
        ("nfs4", False),
        ("cifs", False),
        ("9p", False),
        ("fuse.sshfs", False),
    ],
)
def test_which_drives_can_have_a_log(kind: str, allowed: bool) -> None:
    """The innermost mount counts, and names with spaces are found."""
    lines = [
        "20 1 8:1 / / rw - xfs /dev/a rw",
        f"21 20 0:5 / /mnt/my\\040books rw shared:1 - {kind} b rw",
        "22 20 0:6 / /mnt/my rw - nfs c rw",
    ]
    found = write_ahead_log._mounted_type(lines, Path("/mnt/my books/a/library.sqlite"))
    assert found == kind
    assert (write_ahead_log._REMOTE.match(found) is None) is allowed
    assert write_ahead_log._mounted_type(lines, Path("/home/x")) == "xfs"
