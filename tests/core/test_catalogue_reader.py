"""
Check that reader processes answer as Core does, and that nobody notices when they can't.

They may only make Core faster. So each answer is compared with Core's own, and a reader is
killed, stopped, outdated and refused work while somebody asks.

Example:
    python -m pytest -q tests/core/test_catalogue_reader.py
"""

from __future__ import annotations

import base64
import contextlib
import json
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

from LiuXin_alpha.core import catalogue_reader, reader_process
from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.reader_process import reader_routes
from tests.support.catalogue_questions import fill, questions
from tests.support.core_crash import disposable_database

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


@pytest.fixture(scope="module")
def empty_postgres(tmp_path_factory: Any) -> Iterator[str]:
    """Make one empty library on PostgreSQL. A copy of it takes far less time."""
    server = os.environ.get("LIUXIN_TEST_POSTGRES_URL")
    if not server:
        pytest.skip("LIUXIN_TEST_POSTGRES_URL names no server")
    with disposable_database(server) as (name, url):
        create_core(
            db_type="PostgreSQL",
            database_metadata={"postgres_url": url, "schema": "library"},
            create=True,
            durable_job_path=str(tmp_path_factory.mktemp("empty") / "jobs"),
            enable_maintenance=False,
        ).shutdown()
        yield name


@pytest.fixture(params=["SQLite", "SQLite_apsw", "PostgreSQL"])
def library(request: Any, tmp_path: Path) -> Iterator[dict[str, Any]]:
    """Make room for a library, and say how to connect to it."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")
    if request.param != "PostgreSQL":
        path = str(tmp_path / "library.sqlite")
        yield {
            "db_type": request.param,
            "database_path": path,
            "database_metadata": {"database_path": path},
        }
        return
    template = request.getfixturevalue("empty_postgres")
    server = os.environ["LIUXIN_TEST_POSTGRES_URL"]
    with disposable_database(server, template) as (_name, url):
        (tmp_path / "made").touch()
        metadata = {"postgres_url": url, "schema": "library"}
        yield {"db_type": "PostgreSQL", "database_metadata": metadata}


@pytest.fixture
def opened(library: dict[str, Any], tmp_path: Path) -> Opener:
    """Open one library, as often as a test likes."""

    def open_library(**options: Any) -> Any:
        create = not (tmp_path / "made").exists()
        (tmp_path / "made").touch()
        return create_core(
            **library,
            create=create,
            durable_job_path=str(tmp_path / "jobs"),
            enable_maintenance=False,
            **options,
        )

    return open_library


@pytest.fixture
def file_only(library: dict[str, Any]) -> None:
    """Leave out PostgreSQL, whose files are none of our business."""
    if library["db_type"] == "PostgreSQL":
        pytest.skip("Only SQLite has a file of its own")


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
        _settle(runtime)
        yield runtime


def _settle(core: Any) -> None:
    """Wait until Core has looked for work which was left over. It holds its lock for that."""
    free = 0
    limit = time.monotonic() + 30
    while free < 10:
        assert time.monotonic() < limit, "Core is still busy"
        if core._command_lock.acquire(blocking=False):
            core._command_lock.release()
            free += 1
        else:
            free = 0
        time.sleep(0.03)


def _states(core: Any) -> list[str]:
    return [lane["state"] for lane in core.query("health")["readers"].values()]


@pytest.fixture
def no_hurry(monkeypatch: Any) -> None:
    """
    Don't count short waits for Core's own work as somebody waiting.

    Its worker opens the library after the start, and for each job it is given. That takes
    0.15 s on PostgreSQL, and more on a busy machine.
    """
    monkeypatch.setattr(catalogue_reader, "PATIENCE_SECONDS", 10.0)


@pytest.mark.usefixtures("no_hurry")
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


@pytest.mark.usefixtures("no_hurry")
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


@pytest.mark.parametrize("changes", [1, reader_process.OPENINGS])
def test_new_tables_while_it_opens(
    opened: Opener, library: dict[str, Any], monkeypatch: Any, changes: int
) -> None:
    """PostgreSQL's driver refuses those. That is over soon, unless something is wrong."""
    with opened() as core:
        tries: list[int] = []

        def open_reader(_metadata: Any, _db_type: str) -> str:
            tries.append(len(tries))
            if len(tries) > changes:
                return "open"
            with core.database.macros.transaction() as connection:
                connection.execute(f"CREATE TABLE new{len(tries)} (new_id INTEGER)")
            raise RuntimeError("Schema changed during discovery")

        monkeypatch.setattr(reader_process, "SnapshotReader", open_reader)
        if changes < reader_process.OPENINGS:
            assert reader_process.open_steadily(**_whole(library)) == "open"
        else:
            with pytest.raises(RuntimeError):
                reader_process.open_steadily(**_whole(library))
        assert len(tries) == min(changes + 1, reader_process.OPENINGS)


def test_what_is_wrong_with_a_library_stays_wrong(
    opened: Opener, library: dict[str, Any], monkeypatch: Any
) -> None:
    """Trying again is for tables which have changed."""
    tries: list[object] = []

    def fail(*given: Any) -> None:
        tries.append(given)
        raise RuntimeError("broken")

    monkeypatch.setattr(reader_process, "SnapshotReader", fail)
    opened().shutdown()
    with pytest.raises(RuntimeError):
        reader_process.open_steadily(**_whole(library))
    assert len(tries) == 1


def _whole(library: dict[str, Any]) -> dict[str, Any]:
    """Say how to connect in the words which a reader process is told."""
    return {"metadata": library["database_metadata"], "db_type": library["db_type"]}


def test_it_cannot_write(core: Any, library: dict[str, Any]) -> None:
    """Even a mistake in it can't change the library."""
    script = (
        "import json, sys\n"
        "from LiuXin_alpha.core.reader_process import SnapshotReader\n"
        "library = json.load(sys.stdin)\n"
        "reader = SnapshotReader(library['database_metadata'], library['db_type'])\n"
        "try:\n"
        "    reader._open().execute('DELETE FROM works')\n"
        "except Exception as error:\n"
        "    print('refused:', error)\n"
    )
    said = subprocess.run(
        [sys.executable, "-c", script],
        input=json.dumps(library),
        capture_output=True,
        text=True,
        env=_environment(),
        check=True,
    )
    assert "readonly" in said.stdout or "read-only" in said.stdout
    assert _count(core, "alpha") == 2


def test_many_ask_at_once_and_it_closes_under_them(
    core: Any, library: dict[str, Any], tmp_path: Path
) -> None:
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
    assert _left_behind(library, tmp_path) == 0


@pytest.mark.usefixtures("file_only")
def test_browsing_still_leaves_the_file_as_it_was(core: Any, tmp_path: Path) -> None:
    """The reader opens the library too, and must not change it either."""
    path = tmp_path / "library.sqlite"
    before = path.read_bytes(), path.stat().st_mtime_ns
    assert _count(core, "alpha") == 2
    core.shutdown()
    assert (path.read_bytes(), path.stat().st_mtime_ns) == before
    assert _files(tmp_path) == {""}


def test_it_goes_when_core_is_killed(
    core: Any, opened: Opener, library: dict[str, Any], tmp_path: Path
) -> None:
    """Otherwise nobody could close the library properly again."""
    core.shutdown()
    script = (
        "import json, os, sys\n"
        "from LiuXin_alpha.core.factory import create_core\n"
        "core = create_core(**json.load(sys.stdin),\n"
        "                   durable_job_path=sys.argv[1], enable_maintenance=False)\n"
        "core.command('metadata.create', {'level': 'work', 'data': {'title': 'Last'}})\n"
        "assert core._catalogue_owner.readers.wait_until_ready()\n"
        "assert core.query('browse.works', {'text': 'Last'})['total_count'] == 1\n"
        "os._exit(7)\n"
    )
    ended = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "jobs")],
        input=json.dumps(library),
        text=True,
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
        if _left_behind(library, tmp_path) == 0:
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


def _left_behind(library: dict[str, Any], folder: Path) -> int:
    """Count what is left of readers once their Core has gone."""
    if library["db_type"] != "PostgreSQL":
        return len(_files(folder) - {""})
    return len(_connections(library))


def _connections(library: dict[str, Any]) -> list[tuple[int, str]]:
    """List the readers which the server knows of, and what each is doing."""
    import psycopg2

    connection = psycopg2.connect(library["database_metadata"]["postgres_url"])
    try:
        with connection, connection.cursor() as cursor:
            cursor.execute(
                "SELECT pid, state FROM pg_stat_activity WHERE datname = "
                "current_database() AND application_name = 'liuxin-alpha reader'"
            )
            return [(int(process), str(state)) for process, state in cursor.fetchall()]
    finally:
        connection.close()


@pytest.fixture
def on_postgres(library: dict[str, Any]) -> dict[str, Any]:
    """Run a test which is about the server on PostgreSQL only."""
    if library["db_type"] != "PostgreSQL":
        pytest.skip("SQLite has no server")
    return library


def test_each_keeps_one_idle_connection(on_postgres: dict[str, Any], core: Any) -> None:
    """An open transaction would be in the way of new tables, and of cleaning up."""
    before = sorted(_connections(on_postgres))
    for name, payload in questions():
        with contextlib.suppress(CoreError):
            core.query(name, payload)
    assert sorted(_connections(on_postgres)) == before
    assert [state for _process, state in before] == ["idle", "idle"]


def test_a_lost_connection_needs_a_new_reader(
    on_postgres: dict[str, Any], core: Any
) -> None:
    """The server may be restarted, and whoever asks next is answered all the same."""
    import psycopg2

    old = _reader(core).status()["process"]
    connection = psycopg2.connect(on_postgres["database_metadata"]["postgres_url"])
    with connection, connection.cursor() as cursor:
        for process, _state in _connections(on_postgres):
            cursor.execute("SELECT pg_terminate_backend(%s)", (process,))
    connection.close()
    assert _count(core, "alpha") == 2
    assert _reader(core).wait_until_ready()
    assert _reader(core).status()["process"] != old
    before = _answered(core)
    assert _count(core, "alpha") == 2
    assert _answered(core) == before + 1


@pytest.mark.skipif(sys.platform == "win32", reason="Windows has no /proc")
def test_the_password_is_not_shown(on_postgres: dict[str, Any], core: Any) -> None:
    """Anyone on this computer can read how a process was started."""
    url = on_postgres["database_metadata"]["postgres_url"]
    started = Path(f"/proc/{_reader(core).status()['process']}/cmdline")
    assert started.exists() is Path("/proc").exists()
    if started.exists():
        assert url not in started.read_text()
    assert url not in json.dumps(core.query("health")["readers"])
