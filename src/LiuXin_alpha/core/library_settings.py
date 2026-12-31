"""
List the library settings which people can change, and check their values.

A library's preferences hold anything a client stores there. The ones named here also
change what LiuXin does, so Core refuses a value which it couldn't use.

Example:
    >>> LIBRARY_SETTINGS["cover_store"].default
    'book'
"""

from __future__ import annotations

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


@dataclass(frozen=True, slots=True)
class LibrarySetting:
    """
    Describe one setting.

    Example:
        >>> LibrarySetting("on", "Whether to do it.", ("on", "off"), lambda _, value: value).default
        'on'


    :ivar default: The value used when nothing is set.
    :ivar summary: What it decides, for a list of settings.
    :ivar choices: The values it takes, in words.
    :ivar check: Returns the value to store, or raises ``CoreDispatchError``.
    """

    default: str
    summary: str
    choices: tuple[str, ...]
    check: Callable[[CoreRuntime, Any], Any]


def _cover_store(runtime: CoreRuntime, value: Any) -> str:
    """
    Check where covers should go: a named choice, or a Store in this library.

    Example:
        >>> _cover_store(None, "Default")
        'default'


    :param runtime: Runtime whose Stores may be named.
    :param value: The value asked for.
    :return: The value to store.
    :raises CoreDispatchError: If it is not text, or names no one Store.
    """
    from LiuXin_alpha.core.program_services.ingest import _ingest_storage
    from LiuXin_alpha.ingest.embedded_metadata.covers import (
        COVERS_BOOK_STORE,
        COVERS_DEFAULT_STORE,
        COVERS_OFF,
        CoverNotStored,
        cover_choice,
        named_store,
    )

    if not isinstance(value, str) or not value.strip():
        raise CoreDispatchError("`cover_store` must be book, default, off or a Store.")
    choice = cover_choice({"cover_store": value})
    if choice in {COVERS_BOOK_STORE, COVERS_DEFAULT_STORE, COVERS_OFF}:
        return choice
    try:
        named_store(_ingest_storage(runtime), choice)
    except CoverNotStored as exc:
        raise CoreDispatchError(f"`cover_store` can't be used: {exc}.") from exc
    return choice


def _backup_copies(_runtime: CoreRuntime, value: Any) -> int:
    """
    Check how many backup copies to want.

    Example:
        >>> _backup_copies(None, "2"), _backup_copies(None, "off")
        (2, 0)


    :param value: The value asked for.
    :return: The number to store.
    :raises CoreDispatchError: If it is not a whole number from 0 to 100, or off.
    """
    from LiuXin_alpha.storage.backup_copies import parsed_copies

    copies = parsed_copies(value)
    if copies is None:
        raise CoreDispatchError("`backup_copies` must be a number from 0 to 100.")
    return copies


def _reader_processes(_runtime: CoreRuntime, value: Any) -> int | str:
    """
    Check a value for the reader_processes setting.

    Example:
        >>> _reader_processes(None, " off "), _reader_processes(None, 2)
        (0, 2)


    :param _runtime: Not needed.
    :param value: The value asked for.
    :return: The value to store.
    :raises CoreDispatchError: If it is none of auto, off, 0, 1 and 2.
    """
    known: dict[str | None, int | str] = {
        "auto": "auto",
        "0": 0,
        "off": 0,
        "1": 1,
        "2": 2,
    }
    chosen = None if isinstance(value, bool) else str(value).strip().casefold()
    if chosen not in known:
        raise CoreDispatchError("`reader_processes` must be auto, off, 0, 1 or 2.")
    return known[chosen]


def reader_processes(macros: Any) -> int | str:
    """
    Read how many reader processes a library asks for.

    Example:
        >>> reader_processes(database.macros)  # doctest: +SKIP
        'auto'


    :param macros: The library's portable SQL macros.
    :return: 0, 1, 2 or ``"auto"``, which is also the answer to a value nobody understands.
    """
    rows = macros.get_rows("preferences", where={"preference_key": "reader_processes"})
    for row in rows:
        try:
            return _reader_processes(None, json.loads(row["preference_value"]))  # type: ignore[arg-type]
        except CoreDispatchError, TypeError, ValueError:
            break
    return "auto"


def _write_ahead_log(_runtime: CoreRuntime, value: Any) -> str:
    """
    Check a value for the write_ahead_log setting.

    Example:
        >>> _write_ahead_log(None, " OFF ")
        'off'


    :param _runtime: Not needed.
    :param value: The value asked for.
    :return: The value to store.
    :raises CoreDispatchError: If it is neither auto nor off.
    """
    from LiuXin_alpha.databases.write_ahead_log import wanted

    chosen = wanted(value)
    if chosen is None:
        raise CoreDispatchError("`write_ahead_log` must be auto or off.")
    return "auto" if chosen else "off"


LIBRARY_SETTINGS = {
    "cover_store": LibrarySetting(
        default="book",
        summary="Where to save the covers found inside imported books.",
        choices=(
            "book: beside the book, or in the default Store if that is read-only",
            "default: in the default Store",
            "a Store's name or UUID: in that Store",
            "off: nowhere",
        ),
        check=_cover_store,
    ),
    "backup_copies": LibrarySetting(
        default="1",
        summary="How many backup copies each file needs, unless it has its own policy.",
        choices=(
            "1 or more: report a file with fewer as a problem",
            "0 or off: a file needs no backup",
        ),
        check=_backup_copies,
    ),
    "reader_processes": LibrarySetting(
        default="auto",
        summary=(
            "How many processes read the library beside the one which edits it, so that "
            "browsing and searching don't wait. Changes the next time it is opened."
        ),
        choices=(
            "auto: two, once somebody has had to wait",
            "0 or off: none",
            "1: one, for pages",
            "2: another as well, for searches",
        ),
        check=_reader_processes,
    ),
    "write_ahead_log": LibrarySetting(
        default="auto",
        summary=(
            "Whether an open SQLite library has a write-ahead log. "
            "Changes the next time it is opened."
        ),
        choices=(
            "auto: yes, unless it is on a network drive",
            "off: no, so an edit waits for anyone who is reading",
        ),
        check=_write_ahead_log,
    ),
}


def checked_setting(runtime: CoreRuntime, key: str, value: Any) -> Any:
    """
    Check a value for a library preference, if it is one of these settings.

    Example:
        >>> checked_setting(None, "theme", "dark"), checked_setting(None, "cover_store", "OFF")
        ('dark', 'off')


    :param runtime: Runtime whose library it is for.
    :param key: Preference key.
    :param value: The value asked for.
    :return: The value to store.
    :raises CoreDispatchError: If a setting can't take that value.
    """
    setting = LIBRARY_SETTINGS.get(key)
    return value if setting is None else setting.check(runtime, value)


__all__ = ["LIBRARY_SETTINGS", "LibrarySetting", "checked_setting"]
