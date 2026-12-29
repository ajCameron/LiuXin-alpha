"""
Check that racing clients got what some one-at-a-time order would have given them.

Core promises that commands happen one after another, whoever sends them. ``Recorder``
notes every command and read which clients make. ``replay`` then runs the same commands
alone, in the order the catalogue recorded them, on a copy of the starting catalogue. Each
answer and refusal must be the same, each read must match a moment while it was running,
and both catalogues must end the same.

Example:
    >>> recorder = Recorder(runtime)  # doctest: +SKIP
    >>> recorder.command(client, "metadata.create", {"data": {"title": "A"}})  # doctest: +SKIP
    >>> replay(recorder, alone)  # doctest: +SKIP
"""

from __future__ import annotations

import json
import re
import threading
from dataclasses import dataclass
from typing import Any

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreError
from LiuXin_alpha.core.proxies.remote import RemoteProxyError
from LiuXin_alpha.core.wire import to_wire

JOURNAL = "application_command_outcomes"
# When and where something was stored, and how it was answered, but not what it says.
UNSTABLE = re.compile(
    r"datestamp|timestamp|_uuid$|^uuid$|_created|_modified|_ms$|^generation$|^cache$"
    r"|^provenance$|^source$|^consistency$|^command_id$|^message$|^replayed$|receipt_id"
)
TOKEN = re.compile(r"(?<![0-9a-f])[0-9a-f]{64}(?![0-9a-f])")
SKIPPED_TABLES = re.compile(
    r"^(application_command|catalog_changes|catalog_repair_receipts|catalog_change_log|sqlite_|search_index|"
    r"hashes|maintenance_|dirtied|core_|database_metadata)"
)


def steady(value: Any) -> Any:
    """
    Leave out what may differ between two runs of the same commands.

    Example:
        >>> steady({"title": "A", "generation": 4, "works": [{"work_uuid": "x"}]})
        {'title': 'A', 'works': [{}]}


    :param value: A wire value, or a row.
    :return: The same value without times, random names and cache details.
    """
    if isinstance(value, dict):
        kept = {k: steady(v) for k, v in value.items() if not UNSTABLE.search(str(k))}
        # Equal priorities are in no promised order: caches and SQL differ.
        for name in ("tags", "series"):
            if isinstance(kept.get(name), list):
                kept[name].sort(key=lambda entry: json.dumps(entry, sort_keys=True))
        return kept
    if isinstance(value, (list, tuple)):
        return [steady(item) for item in value]
    return TOKEN.sub("(token)", value) if isinstance(value, str) else value


def differences(one: Any, other: Any, path: str = "") -> list[str]:
    """
    Say where two wire values differ, for a failing test to show.

    Example:
        >>> differences({"a": [1, 2]}, {"a": [1, 3], "b": 0})
        ['/a/1: 2, but alone 3', '/b: (nothing), but alone 0']


    :param one: What a racing client was told.
    :param other: What the same command says alone.
    :param path: Where these values are, in the whole answer.
    :return: Each place and both values.
    """
    if isinstance(one, list) and isinstance(other, list) and len(one) == len(other):
        one, other = dict(enumerate(one)), dict(enumerate(other))
    if isinstance(one, dict) and isinstance(other, dict):
        return [
            line
            for key in sorted({*one, *other})
            for line in differences(
                one.get(key, "(nothing)"), other.get(key, "(nothing)"), f"{path}/{key}"
            )
        ]
    return [] if one == other else [f"{path}: {one}, but alone {other}"]


@dataclass
class Sent:
    """
    Keep one command and what its client was told.

    Example:
        >>> Sent("1", "metadata.create", {}, None, "invalid_payload").code
        'invalid_payload'


    :ivar command_id: Its identity in the catalogue's journal.
    :ivar name: Route.
    :ivar payload: What was sent.
    :ivar answer: The result, or None if it was refused.
    :ivar code: The refusal's code, or None if it succeeded.
    :ivar said: The refusal in words, for a failing test to show.
    """

    command_id: str
    name: str
    payload: dict[str, Any]
    answer: Any
    code: str | None
    said: str = ""


@dataclass
class Seen:
    """
    Keep one read, and how many commands were recorded before and after it.

    Example:
        >>> Seen("metadata.search", {}, {}, None, 1, 3).after
        3


    :ivar name: Route.
    :ivar payload: What was asked.
    :ivar answer: The result, or None if it was refused.
    :ivar code: The refusal's code, or None if it succeeded.
    :ivar before: Commands already recorded when it was asked.
    :ivar after: Commands recorded once it was answered.
    """

    name: str
    payload: dict[str, Any]
    answer: Any
    code: str | None
    before: int
    after: int


def outcome(call: Any) -> tuple[Any, str | None, str]:
    """
    Run a client's call, and return its result or its refusal.

    Example:
        >>> outcome(lambda: {"a": (1,)})
        ({'a': [1]}, None, '')


    :param call: Sends one command or query.
    :return: The wire result, the refusal's code and its message.
    """
    try:
        return to_wire(call()), None, ""
    except (CoreError, RemoteProxyError) as error:
        code = str(error.code)
        if code == "handler_error":  # Say what kind, as most kinds would be a bug.
            code += ":" + str((error.details or {}).get("exception_type"))
        return None, code, str(error)


class Recorder:
    """
    Pass clients' calls on to Core, and keep what was asked and answered.

    Example:
        >>> recorder = Recorder(runtime)  # doctest: +SKIP


    :ivar sent: Every command, by its identity.
    :ivar seen: Every read.
    """

    def __init__(self, runtime: Any) -> None:
        self.runtime = runtime
        self.sent: dict[str, Sent] = {}
        self.seen: list[Seen] = []
        self._lock = threading.Lock()

    def order(self) -> list[str]:
        """List the recorded commands, oldest first."""
        return order(self.runtime.database)

    def command(self, client: Any, name: str, payload: dict[str, Any]) -> Sent:
        """Send a command, and keep its outcome."""
        command = CoreCommand(name, payload)
        answer, code, said = outcome(lambda: client.execute_command(command).result)
        sent = Sent(command.command_id, name, payload, answer, code, said)
        with self._lock:
            self.sent[command.command_id] = sent
        return sent

    def query(self, client: Any, name: str, payload: dict[str, Any]) -> Seen:
        """Ask something, and keep the answer with when it was asked."""
        before = len(self.order())
        answer, code, _ = outcome(lambda: client.query(name, payload))
        seen = Seen(name, payload, answer, code, before, len(self.order()))
        with self._lock:
            self.seen.append(seen)
        return seen


def order(database: Any) -> list[str]:
    """
    Read the order in which the catalogue recorded commands.

    Commands commit one at a time, so SQLite's row numbers and PostgreSQL's transaction
    numbers both rise with each.

    Example:
        >>> order(database)  # doctest: +SKIP
        ['first', 'second']


    :param database: Open catalogue.
    :return: Command identities, oldest first.
    """
    schema = getattr(database.driver, "schema", None)
    table, place = (
        (f'"{schema}".{JOURNAL}', "xmin::text::bigint")
        if schema
        else (JOURNAL, "rowid")
    )
    with database.macros.read_transaction() as connection:
        exists = connection.execute(
            "SELECT to_regclass(?)"
            if schema
            else "SELECT max(name) FROM sqlite_master WHERE name = ?",
            (table,),
        ).fetchone()
        if exists[0] is None:
            return []
        rows = connection.execute(
            f"SELECT command_id FROM {table} ORDER BY {place}"
        ).fetchall()
    return [row[0] for row in rows]


def contents(database: Any) -> dict[str, list[str]]:
    """
    Read every stored row, without times and random names.

    Example:
        >>> contents(database)["works"]  # doctest: +SKIP
        ['{"work_id": 1, "work_title": "A"}']


    :param database: Open catalogue.
    :return: Each table's rows as sorted JSON.
    """
    tables = {}
    for table in sorted(database.driver_wrapper.get_tables()):
        if not SKIPPED_TABLES.search(table):
            tables[table] = sorted(
                json.dumps(steady(dict(row)), sort_keys=True, default=str)
                for row in database.macros.get_rows(table)
            )
    return tables


def with_fresh_token(client: Any, sent: Sent, held: dict[str, Any]) -> dict[str, Any]:
    """
    Give a command a token which is as current as the one its client sent.

    Tokens cover times to the second, so no two runs share them. One is still current if
    what the client read is still what the catalogue says.

    Example:
        >>> with_fresh_token(client, sent, held)  # doctest: +SKIP
        {'entity_id': 1, 'data': {'title': 'A'}}


    :param client: The replaying Core's client.
    :param sent: A command about to be repeated.
    :param held: What each token stood for.
    :return: Its payload, with a token which this Core will judge as the race did.
    :raises AssertionError: If the race accepted a token whose record had changed.
    """
    payload = dict(sent.payload)
    if isinstance(revision := payload.get("expected_revision"), dict):
        old = TOKEN.findall(revision["digest"])[0]
        now = outcome(
            lambda: client.query("metadata.read_for_edit", revision["reference"])
        )[0]
        fresh = now and now["revision"]
        payload["expected_revision"] = {**revision, "digest": "out of date"}
    elif "expected_state" in payload:
        old = payload["expected_state"]
        look = {k: v for k, v in payload.items() if k != "expected_state"} | {
            "dry_run": True
        }
        now = outcome(lambda: client.command(sent.name, look))[0]
        fresh = now and now["state"]
        payload["expected_state"] = "0" * 64
    else:
        return payload
    current = now is not None and steady(now) == held[old]
    assert current or sent.code is not None, (
        f"{sent.name} {sent.payload} was accepted, but its record had changed: "
        + "\n  ".join(differences(held[old], steady(now)))
    )
    # A conflict over a time alone cannot be told from one over content.
    if current and sent.code != "metadata_conflict":
        payload[
            "expected_revision" if "expected_revision" in payload else "expected_state"
        ] = fresh
    return payload


def replay(recorder: Recorder, alone: Any, client: Any) -> None:
    """
    Run the recorded commands one at a time, and compare everything with the race.

    Example:
        >>> replay(recorder, alone, LocalCoreClient(alone))  # doctest: +SKIP


    :param recorder: What the racing clients sent, asked and were told.
    :param alone: A Core on an untouched copy of the starting catalogue.
    :param client: That Core's only client.
    :raises AssertionError: At the first answer no one-at-a-time order explains.
    """
    history = recorder.order()
    assert set(history) >= {
        sent.command_id for sent in recorder.sent.values() if sent.code is None
    }, "A command succeeded without being recorded"
    # What each edit token stood for, when a client was given it.
    held = {
        token: steady(told.answer)
        for told in (*recorder.seen, *recorder.sent.values())
        if "expected_state" not in told.payload
        for token in TOKEN.findall(json.dumps(told.answer))
    }
    waiting = list(recorder.seen)
    explained: set[int] = set()
    # An observed command is recorded before it takes effect; others with it.
    early = {
        place
        for place, name in enumerate(history, 1)
        if alone_observes(alone, recorder.sent[name].name)
    }

    def look(place: int) -> None:
        for seen in list(waiting):
            first = seen.before - (seen.before in early)
            if not first <= place <= seen.after:
                continue
            answer, code, _ = outcome(
                lambda seen=seen: client.query(seen.name, seen.payload)
            )
            if (steady(answer), code) == (steady(seen.answer), seen.code):
                explained.add(id(seen))
            if place == seen.after:
                waiting.remove(seen)
            if place == seen.after and id(seen) not in explained:
                told = differences(steady(seen.answer), steady(answer))
                raise AssertionError(
                    f"{seen.name} {seen.payload}, asked between commands {first} and {place}: "
                    + "\n  ".join([f"{seen.code}, but alone {code}", *told])
                )

    look(0)
    for place, name in enumerate(history, 1):
        sent = recorder.sent[name]
        if sent.name == "cache.reload":
            look(place)
            continue
        payload = with_fresh_token(client, sent, held)
        answer, code, said = outcome(lambda: client.command(sent.name, payload))
        assert (steady(answer), code) == (steady(sent.answer), sent.code), (
            f"Command {place}, {sent.name} {sent.payload}: "
            + "\n  ".join(
                [
                    f"{sent.code} {sent.said}, but alone {code} {said}",
                    *differences(steady(sent.answer), steady(answer)),
                ]
            )
        )
        look(place)
    assert not waiting
    raced, single = contents(recorder.runtime.database), contents(alone.database)
    assert raced.keys() == single.keys()
    for table, rows in raced.items():
        assert rows == single[table], table


def alone_observes(runtime: Any, name: str) -> bool:
    """Say whether a route is recorded before it takes effect."""
    registration = runtime._command_handlers[name]
    return registration.description.recovery != "transactional"
