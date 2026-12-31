"""
Check that reader processes answer as Core does, and that nobody notices when they can't.

They may only make Core faster. So each answer is compared with Core's own, and a reader is
killed, stopped, outdated and refused work while somebody asks.

Example:
    python -m pytest -q tests/core/test_catalogue_reader.py
"""

from __future__ import annotations

import base64
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.core import catalogue_reader
from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.reader_process import reader_routes
from tests.support.catalogue_questions import fill, questions

TITLES = ["beta", "Alpha", "Straße", "alpha", "Émile", "Zeta", "gamma"]
type Opener = Callable[..., Any]


def _fill(core: Any) -> None:
    """Make Works with tags, some of them of equal priority and added in reverse."""
    macros = core.database.macros
    with macros.transaction():
        works = [macros.insert_row("works", {"work_title": title}) for title in TITLES]
        tags = [macros.insert_row("tags", {"tag": name}) for name in ("Few", "Many")]
        person = macros.insert_row(
            "agents", {"agent_canonical_name": "Jane", "agent_type": "person"}
        )
        macros.insert_row("human_agents", {"human_agent_agent_id": person})
        for tag, members in ((tags[1], works[1:]), (tags[0], works[:3])):
            for work in members:
                macros.insert_row(
                    "tag_work_links",
                    {
                        "tag_work_link_tag_id": tag,
                        "tag_work_link_work_id": work,
                        "tag_work_link_priority": works.index(work),
                    },
                )
        macros.insert_row(
            "agent_work_links",
            {
                "agent_work_link_agent_id": person,
                "agent_work_link_work_id": works[1],
                "agent_work_link_priority": 1,
            },
        )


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
            enable_maintenance=False,
            **options,
        )

    return open_library


@pytest.fixture
def filled(opened: Opener) -> Opener:
    """Fill the library, and ask for both readers."""
    with opened() as first:
        first.command("preferences.set", {"key": "reader_processes", "value": 2})
        _fill(first)
    return opened


@pytest.fixture
def core(filled: Opener) -> Iterator[Any]:
    """Open the filled library, with its readers ready."""
    with filled(cache_type="schema_backed") as runtime:
        assert runtime._catalogue_owner.readers.wait_until_ready()
        yield runtime


def _reader(core: Any, lane: str = "searches") -> Any:
    """Find one reader; the one for searches is what ``_count`` asks."""
    return core._catalogue_owner.readers.lanes[lane]


def _answered(core: Any) -> int:
    """Count the answers which readers gave."""
    return sum(lane["answered"] for lane in core.query("health")["readers"].values())


def _own_answer(core: Any, name: str, payload: dict[str, Any]) -> Any:
    """Ask Core itself, as if it had no readers."""
    owner = core._catalogue_owner
    readers, owner.readers = owner.readers, None
    try:
        return core.query(name, payload)
    finally:
        owner.readers = readers


def _content(answer: Any) -> Any:
    """Leave out what says who answered, and the ID which each OPF file gets at random."""
    if isinstance(answer, list):
        return [_content(value) for value in answer]
    if not isinstance(answer, dict):
        return answer
    if set(answer) == {"base64"} or "base64" in answer:
        text = base64.b64decode(answer["base64"]).decode()
        return [line for line in text.splitlines() if "uuid_id" not in line]
    return {
        key: _content(value)
        for key, value in answer.items()
        if key not in {"source", "consistency", "generation"}
    }


def _add(core: Any, title: str) -> None:
    core.command("metadata.create", {"level": "work", "data": {"title": title}})


def _count(core: Any, text: str) -> int:
    return int(core.query("browse.works", {"text": text})["total_count"])


@pytest.mark.parametrize("cache", [None, "schema_backed"])
def test_every_answer_is_the_one_core_gives(opened: Opener, cache: str | None) -> None:
    """And the readers give them all themselves, without a refusal."""
    with opened() as first:
        first.command("preferences.set", {"key": "reader_processes", "value": 2})
        fill(first)
    with opened(cache_type=cache) as core:
        assert core._catalogue_owner.readers.wait_until_ready()
        for number, (name, payload) in enumerate(questions(), 1):
            # After a write, a reader can't lean on what an earlier question looked up.
            core.command("preferences.set", {"key": "asked", "value": number})
            found = core.query(name, payload)
            assert _answered(core) == number, (name, core.query("health")["readers"])
            assert _content(found) == _content(_own_answer(core, name, payload)), name


def test_every_route_is_asked(opened: Opener) -> None:
    """A route which is declared for readers has to be in the test above."""
    asked = {name for name, _payload in questions()}
    with opened() as core:
        declared = {
            name
            for name, registration in core._query_handlers.items()
            if registration.by_reader is not None
        }
    assert asked == declared == set(reader_routes())


def test_nothing_is_remembered_from_before_a_write(core: Any) -> None:
    """A Catalog remembers custom fields, and a new name for one changes no tables."""
    field = {"label": "shelf", "name": "Shelf", "datatype": "text"}
    core.command("custom-fields.native.create", {"attachment": "works", **field})
    plan = {
        "kind": "migration",
        "field": ["works", "shelf"],
        "changes": {"name": "Bookcase"},
    }
    assert core._catalogue_owner.readers.wait_until_ready()
    assert "Shelf" in str(core.query("catalog.fields.list"))
    previewed = core.query("custom-fields.native.plan", plan)
    core.command(
        "custom-fields.native.apply",
        {**plan, "fingerprint": previewed["fingerprint"]},
    )
    assert core._catalogue_owner.readers.wait_until_ready()
    before = _answered(core)
    found = core.query("catalog.fields.list")
    assert _answered(core) == before + 1
    assert "Bookcase" in str(found)
    assert found == _own_answer(core, "catalog.fields.list", {})


def _hold_core(core: Any, seconds: float) -> threading.Thread:
    """Keep Core busy for a while, as a long command would."""
    held = threading.Event()

    def hold() -> None:
        with core._command_lock:
            held.set()
            time.sleep(seconds)

    holder = threading.Thread(target=hold)
    holder.start()
    assert held.wait(10)
    return holder


@pytest.fixture
def patient(opened: Opener) -> Iterator[Any]:
    """Open a filled library which has no settings of its own."""
    with opened() as first:
        _fill(first)
        # A library's first command adds a table for them, and new tables need new readers.
        _add(first, "Lady Susan")
    with opened(cache_type="schema_backed") as runtime:
        yield runtime


def _states(core: Any) -> list[str]:
    return [lane["state"] for lane in core.query("health")["readers"].values()]


def test_whoever_is_alone_starts_none(patient: Any) -> None:
    """A short command would only be slowed down by them."""
    for name, payload in (("browse.works", {}), ("metadata.search", {})):
        for _ in range(3):
            patient.query(name, payload)
    _add(patient, "Emma")
    assert _states(patient) == ["asleep", "asleep"]
    assert all(
        lane["process"] is None for lane in patient.query("health")["readers"].values()
    )


@pytest.mark.parametrize("waits", ["reader", "writer"])
def test_they_start_when_somebody_has_to_wait(patient: Any, waits: str) -> None:
    """Whoever writes waits for Core, and the next one who reads doesn't."""
    holder = _hold_core(patient, 1.0)
    if waits == "reader":
        assert _count(patient, "alpha") == 2
    else:
        _add(patient, "Emma")
    holder.join()
    assert "asleep" not in _states(patient)
    assert patient._catalogue_owner.readers.wait_until_ready()
    before = _answered(patient)
    assert _count(patient, "alpha") == 2
    assert patient.query("browse.works", {})["total_count"] >= len(TITLES)
    assert _answered(patient) == before + 2


def test_the_first_who_waits_gets_the_reader_too(patient: Any) -> None:
    """A search may take minutes, and a reader is ready in seconds."""
    held, done = threading.Event(), threading.Event()

    def hold() -> None:
        with patient._command_lock:
            held.set()
            done.wait(120)

    holder = threading.Thread(target=hold)
    holder.start()
    try:
        assert held.wait(10)
        assert _count(patient, "alpha") == 2
        assert holder.is_alive()
        assert _reader(patient).status()["answered"] == 1
    finally:
        done.set()
        holder.join()


def test_they_end_when_nobody_asks(opened: Opener, monkeypatch: Any) -> None:
    """The memory goes back, and that isn't counted as a failure."""
    monkeypatch.setattr(catalogue_reader, "IDLE_SECONDS", 0.5)
    with opened() as core:
        _fill(core)
        for _ in range(catalogue_reader.FAILURES_ALLOWED + 1):
            assert core._catalogue_owner.readers.wait_until_ready()
            for lane in ("pages", "searches"):
                _reader(core, lane)._process.child.wait(30)
            assert _count(core, "alpha") == 2
            assert core.query("browse.works", {})["total_count"] == len(TITLES)
            assert _states(core) == ["asleep", "asleep"]
        assert _reader(core).status()["problem"] is None


def test_a_cache_needs_room(patient: Any, monkeypatch: Any) -> None:
    """A second copy of a big library must not push other programs out of memory."""
    monkeypatch.setattr(catalogue_reader, "free_memory", lambda: 0)
    readers = patient._catalogue_owner.readers
    assert not readers.wait_until_ready()
    assert _count(patient, "alpha") == 2
    assert patient.query("browse.works", {})["total_count"] == len(TITLES) + 1
    assert _states(patient) == ["ready", "not started"]
    assert "memory" in _reader(patient).status()["problem"]
    # It is looked at again, since other programs end too.
    monkeypatch.setattr(catalogue_reader, "free_memory", lambda: 2**40)
    assert readers.wait_until_ready()
    assert _states(patient) == ["ready", "ready"]


def test_they_can_be_turned_off(opened: Opener) -> None:
    """Then nobody gets any, however long they wait."""
    with opened() as first:
        first.command("preferences.set", {"key": "reader_processes", "value": "off"})
        _fill(first)
        with pytest.raises(CoreError, match="reader_processes"):
            first.command("preferences.set", {"key": "reader_processes", "value": 7})
    with opened() as core:
        holder = _hold_core(core, 0.5)
        assert _count(core, "alpha") == 2
        holder.join()
        assert core._catalogue_owner.readers is None
        assert core.query("health")["readers"] is None


def test_one_process_is_for_pages_only(opened: Opener) -> None:
    """Core searches by itself then, so that a page still waits for nothing."""
    with opened() as first:
        first.command("preferences.set", {"key": "reader_processes", "value": 1})
        _fill(first)
    with opened() as core:
        assert core._catalogue_owner.readers.wait_until_ready()
        assert core.query("browse.works", {})["total_count"] == len(TITLES)
        assert _count(core, "alpha") == 2
        assert core.query("metadata.search", {"query": "alpha"})["total_count"] == 2
        assert list(core.query("health")["readers"]) == ["pages"]
        assert _answered(core) == 1


@pytest.mark.skipif(sys.platform == "win32", reason="Windows can't pause a process")
def test_a_page_does_not_wait_for_a_search(core: Any) -> None:
    """A reader does one thing at a time, which is why there are two."""
    searching = _reader(core).status()["process"]
    os.kill(searching, signal.SIGSTOP)
    searcher = threading.Thread(target=_count, args=(core, "alpha"))
    searcher.start()
    try:
        for _ in range(3):
            assert core.query("browse.works", {})["total_count"] == len(TITLES)
        assert searcher.is_alive()
        assert _reader(core, "pages").status()["answered"] == 3
    finally:
        os.kill(searching, signal.SIGCONT)
        searcher.join()


def test_a_finished_write_is_always_seen(core: Any) -> None:
    """Whoever is told that something was saved finds it at once."""
    before = _answered(core)
    for number in range(25):
        _add(core, f"Persuasion {number}")
        assert _count(core, "persuasion") == number + 1
        # This one comes from the reader's cache, which has to catch up first.
        found = core.query("metadata.search", {"query": "persuasion"})
        assert (found["total_count"], found["source"]) == (number + 1, "cache")
    assert _answered(core) == before + 50


def test_a_page_does_not_wait_for_a_command(core: Any) -> None:
    """This is what readers are for. A long search holds both locks."""
    held, done = threading.Event(), threading.Event()

    def hold() -> None:
        with core._command_lock, core.database.lock:
            held.set()
            done.wait(60)

    holder = threading.Thread(target=hold)
    holder.start()
    try:
        assert held.wait(10)
        started = time.monotonic()
        assert _count(core, "alpha") == 2
        assert time.monotonic() - started < 30
        assert not done.is_set()
    finally:
        done.set()
        holder.join()


def test_an_operation_sees_its_own_changes(core: Any) -> None:
    """A reader can't see what isn't saved yet, so it isn't asked."""
    before = _answered(core)
    macros = core.database.macros
    with macros.transaction():
        macros.insert_row("works", {"work_title": "Sanditon"})
        assert _count(core, "Sanditon") == 1
    with core._command_lock:
        assert _count(core, "Sanditon") == 1
    assert _answered(core) == before
    assert _count(core, "Sanditon") == 1
    assert _answered(core) == before + 1


def test_mistakes_are_reported_as_before(core: Any) -> None:
    """Core gives every error, so programs which know its errors needn't change."""
    for name, payload in (
        ("browse.works", {"limit": -1}),
        ("browse.works", {"category": "nonsense"}),
        ("browse.work", {"work_id": 999}),
        ("browse.works", {"nonsense": 1}),
    ):
        said = []
        for ask in (core.query, lambda *question: _own_answer(core, *question)):
            try:
                said.append(ask(name, payload))
            except CoreError as error:
                said.append((type(error), str(error)))
        assert said[0] == said[1]
    assert _reader(core).status()["state"] == "ready"


def test_a_replaced_route_is_left_alone(core: Any) -> None:
    """A plugin's own way of browsing can't run in the reader."""
    core.register_query_handler("browse.works", lambda _runtime, _query: {"mine": True})
    assert core.query("browse.works", {}) == {"mine": True}


def test_a_dead_reader_is_replaced(core: Any) -> None:
    """The question which finds it dead is answered all the same."""
    dead = _reader(core).status()["process"]
    _reader(core)._process.child.kill()
    _reader(core)._process.child.wait()
    assert _count(core, "alpha") == 2
    assert _reader(core).wait_until_ready()
    assert _reader(core).status()["process"] != dead
    assert _count(core, "alpha") == 2


@pytest.mark.skipif(sys.platform == "win32", reason="Windows can't pause a process")
def test_a_stuck_reader_is_given_up(core: Any, monkeypatch: Any) -> None:
    """It is asked, never answers, and nobody waits for it for ever."""
    monkeypatch.setitem(catalogue_reader.ANSWER_SECONDS, "searches", 0.5)
    stuck = _reader(core).status()["process"]
    os.kill(stuck, signal.SIGSTOP)
    assert _count(core, "alpha") == 2
    assert _reader(core).status()["problem"] is not None
    assert _reader(core).wait_until_ready()
    assert _reader(core).status()["process"] != stuck


def test_one_which_keeps_dying_is_done_without(core: Any) -> None:
    """Starting a process for each page would be slower than having none."""
    for _ in range(catalogue_reader.FAILURES_ALLOWED):
        assert _reader(core).wait_until_ready()
        _reader(core)._process.child.kill()
        _reader(core)._process.child.wait()
        assert _count(core, "alpha") == 2
    assert not _reader(core).wait_until_ready()
    assert _count(core, "alpha") == 2
    assert _reader(core).status()["state"] == "failed"


def test_new_tables_need_a_new_reader(core: Any) -> None:
    """The old one learnt what the tables look like when it opened the library."""
    old = _reader(core).status()["process"]
    with core.database.macros.transaction() as connection:
        connection.execute("CREATE TABLE additions (addition_id INTEGER PRIMARY KEY)")
    assert _count(core, "alpha") == 2
    assert _reader(core).wait_until_ready()
    assert _reader(core).status()["process"] != old
    before = _answered(core)
    assert _count(core, "alpha") == 2
    assert _answered(core) == before + 1


def test_it_cannot_write(core: Any, opened: Opener, tmp_path: Path) -> None:
    """Even a mistake in it can't change the library."""
    db_type = _reader(core)._options["db_type"]
    script = (
        "import sys\n"
        "from LiuXin_alpha.core.reader_process import SnapshotReader\n"
        "reader = SnapshotReader(*sys.argv[1:])\n"
        "try:\n"
        "    reader._connect().execute('DELETE FROM works')\n"
        "except Exception as error:\n"
        "    print('refused:', error)\n"
    )
    said = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "library.sqlite"), db_type],
        capture_output=True,
        text=True,
        env=_environment(),
        check=True,
    )
    assert "readonly" in said.stdout or "read-only" in said.stdout
    assert _count(core, "alpha") == 2


def test_many_ask_at_once_and_it_closes_under_them(core: Any, tmp_path: Path) -> None:
    """Whoever is late is told that Core has closed, and nothing is left behind."""
    wrong: list[Any] = []
    children = [_reader(core, lane)._process.child for lane in ("pages", "searches")]
    started = threading.Barrier(7)

    def ask() -> None:
        started.wait()
        while True:
            try:
                if (found := _count(core, "alpha")) != 2:
                    wrong.append(found)
            except CoreError:
                return
            except Exception as error:
                wrong.append(error)
                return

    askers = [threading.Thread(target=ask) for _ in range(6)]
    for asker in askers:
        asker.start()
    started.wait()
    time.sleep(0.5)
    core.shutdown()
    for asker in askers:
        asker.join(60)
        assert not asker.is_alive()
    assert wrong == []
    assert all(child.poll() is not None for child in children)
    assert _files(tmp_path) == {""}


def test_browsing_still_leaves_the_file_as_it_was(core: Any, tmp_path: Path) -> None:
    """The reader opens the library too, and must not change it either."""
    path = tmp_path / "library.sqlite"
    before = path.read_bytes(), path.stat().st_mtime_ns
    assert _count(core, "alpha") == 2
    core.shutdown()
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before
    assert _files(tmp_path) == {""}


def test_it_goes_when_core_is_killed(core: Any, opened: Opener, tmp_path: Path) -> None:
    """Otherwise nobody could close the library properly again."""
    core.shutdown()
    script = (
        "import os, sys\n"
        "from LiuXin_alpha.core.factory import create_core\n"
        "core = create_core(database_path=sys.argv[1], db_type=sys.argv[2],\n"
        "                   durable_job_path=sys.argv[3], enable_maintenance=False)\n"
        "core.command('metadata.create', {'level': 'work', 'data': {'title': 'Last'}})\n"
        "assert core._catalogue_owner.readers.wait_until_ready()\n"
        "assert core.query('browse.works', {'text': 'Last'})['total_count'] == 1\n"
        "os._exit(7)\n"
    )
    ended = subprocess.run(
        [
            sys.executable,
            "-c",
            script,
            str(tmp_path / "library.sqlite"),
            _reader(core)._options["db_type"],
            str(tmp_path / "jobs"),
        ],
        env=_environment(),
        stdout=subprocess.DEVNULL,
        check=False,
    )
    assert ended.returncode == 7
    limit = time.monotonic() + 30
    while True:
        with opened() as again:
            assert _count(again, "Last") == 1
        # Only the last process to have the library open can turn its log off.
        if _files(tmp_path) == {""}:
            break
        assert time.monotonic() < limit, "The reader outlived its Core"
        time.sleep(0.2)


def _environment() -> dict[str, str]:
    from LiuXin_alpha.core.owner_host import child_environment

    return child_environment()


def _files(folder: Path) -> set[str]:
    """Name the library's own files."""
    names = {path.name for path in folder.glob("library.sqlite*")}
    return {name.removeprefix("library.sqlite") for name in names} - {".core.lock"}
