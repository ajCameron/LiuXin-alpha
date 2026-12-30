"""
Keep a write-ahead log beside a SQLite library while a Core is changing it.

With SQLite's usual journal nobody can commit while anyone reads. With a write-ahead log
readers and the writer don't wait for each other. It needs two more files, ``-wal`` and
``-shm``. Core turns it on before the first command and off when it closes the library, so a
closed library is one file, and one which was only browsed hasn't changed at all. After a
crash those files belong to the library, and SQLite uses them when it is next opened.

Python's ``sqlite3`` and ``apsw`` each have a SQLite of their own, and two of those in one
process undo each other's file locks. So ``settle`` and ``end`` are for when nothing else in
this process has the library open, and ``begin`` takes a connection from its driver.

Example:
    >>> wanted("off"), wanted("auto"), wanted("sometimes")
    (False, True, None)
"""

from __future__ import annotations

import ctypes
import json
import os
import re
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from LiuXin_alpha.utils.logging import default_log

WRITE_AHEAD_LOG_SETTING = "write_ahead_log"
DEFAULT_WRITE_AHEAD_LOG = "auto"

# A log this large is cut back to it once its changes are in the library.
LOG_BYTES_KEPT = 64 * 1024 * 1024

# Seconds to wait for someone else who has the library open.
_PATIENCE = 2.0

# Drives reached over a network, or through another system's files, share no memory between
# processes, which a write-ahead log needs. WSL reaches Windows drives through 9p.
_REMOTE = re.compile(
    r"^(nfs\d*|cifs|smb\d*|smbfs|9p|drvfs|v9fs|virtiofs|vboxsf|afs|ceph|gfs2?|ocfs2|"
    r"lustre|glusterfs|davfs2?|fuse(?!blk).*)$"
)


def wanted(value: object) -> bool | None:
    """
    Read a value of the setting.

    Example:
        >>> wanted(" OFF "), wanted(True)
        (False, None)


    :param value: The value: auto or off.
    :return: Whether to use a log where the drive allows it, or None for any other value.
    """
    text = value.strip().casefold() if isinstance(value, str) else None
    return {"auto": True, "off": False}.get(text) if text is not None else None


def drive_allows_log(path: str | os.PathLike[str]) -> bool:
    """
    Tell whether the drive holding a file is a local one, as far as the system says.

    Example:
        >>> drive_allows_log(r"\\\\\\\\server\\\\books\\\\library.sqlite") or os.name != "nt"
        True


    :param path: The file.
    :return: False if it is known to be reached through a network or another system.
    """
    resolved = Path(path).resolve()
    if os.name == "nt":
        return _windows_drive_is_local(resolved)
    try:
        lines = Path("/proc/self/mountinfo").read_text(errors="replace").splitlines()
    except OSError:
        return True
    return _REMOTE.match(_mounted_type(lines, resolved)) is None


def _mounted_type(lines: list[str], path: Path) -> str:
    """
    Find the type of the file system holding a path, in Linux's list of them.

    Example:
        >>> _mounted_type(["1 0 0:1 / / rw - ext4 a rw", "2 1 0:2 / /mnt/c rw - 9p b rw"], Path("/mnt/c/x"))
        '9p'


    :param lines: Lines of ``/proc/self/mountinfo``.
    :param path: A resolved path.
    :return: The type, or an empty string.
    """
    best, found = -1, ""
    for line in lines:
        before, separator, after = line.partition(" - ")
        fields = before.split()
        if not separator or len(fields) < 5 or not after.split():
            continue
        # Spaces and such are written as octal codes.
        place = Path(
            re.sub(r"\\([0-7]{3})", lambda code: chr(int(code[1], 8)), fields[4])
        )
        # A later mount on the same folder hides the earlier one.
        if path.is_relative_to(place) and len(place.parts) >= best:
            best, found = len(place.parts), after.split()[0].casefold()
    return found


def _windows_drive_is_local(path: Path) -> bool:
    """
    Ask Windows whether a path is on this computer.

    Example:
        >>> _windows_drive_is_local(Path("C:/library.sqlite"))  # doctest: +SKIP
        True


    :param path: A resolved path.
    :return: False for a network share or a drive letter standing for one.
    """
    if str(path).startswith(("\\\\", "//")):
        return False
    windows: Any = getattr(ctypes, "windll", None)
    if windows is None:
        return True
    remote = 4
    return bool(windows.kernel32.GetDriveTypeW(path.anchor) != remote)


@contextmanager
def _opened(path: str, db_type: str) -> Iterator[Any]:
    """
    Open an existing library with the SQLite which its driver uses.

    Example:
        >>> with _opened("library.sqlite", "SQLite") as connection: ...  # doctest: +SKIP


    :param path: The library's file, which is not created.
    :param db_type: Its driver's name.
    :return: A context giving a connection outside any transaction.
    """
    connection: Any
    if "apsw" in db_type.casefold():
        import apsw

        connection = apsw.Connection(path, flags=apsw.SQLITE_OPEN_READWRITE)
        connection.setbusytimeout(int(_PATIENCE * 1000))
    else:
        connection = sqlite3.connect(
            f"{Path(path).resolve().as_uri()}?mode=rw",
            uri=True,
            timeout=_PATIENCE,
            isolation_level=None,
        )
    try:
        yield connection
    finally:
        connection.close()


def _first(connection: Any, sql: str) -> Any:
    """
    Give the first value which a statement returns.

    Example:
        >>> _first(sqlite3.connect(":memory:"), "SELECT 7")
        7


    :param connection: An open connection.
    :param sql: The statement.
    :return: The value, or None without one.
    """
    rows = list(connection.execute(sql))
    return rows[0][0] if rows else None


def _setting(connection: Any) -> bool:
    """
    Read whether a library wants a log.

    Example:
        >>> _setting(sqlite3.connect(":memory:"))
        True


    :param connection: A connection to it.
    :return: The setting, or the default if there is none.
    """
    try:
        stored = _first(
            connection,
            "SELECT preference_value FROM preferences "
            f"WHERE preference_key = '{WRITE_AHEAD_LOG_SETTING}'",
        )
        value = wanted(json.loads(stored)) if stored is not None else None
    except Exception:
        value = None  # A library without preferences, or with nonsense in them.
    return bool(wanted(DEFAULT_WRITE_AHEAD_LOG)) if value is None else value


def settle(path: str, db_type: str) -> bool:
    """
    See to a log which a crash left, before a Core opens the library.

    If the library may not have one here, its changes are put into it and it goes.

    Example:
        >>> settle("library.sqlite", "SQLite")  # doctest: +SKIP
        False


    :param path: The library's file.
    :param db_type: Its driver's name.
    :return: Whether it has a log.
    """
    try:
        with open(path, "rb") as file:
            # Bytes 18 and 19 of a SQLite file are 2 if it has a write-ahead log.
            if file.read(20)[18:] != b"\x02\x02":
                return False
        with _opened(path, db_type) as connection:
            if not drive_allows_log(path):
                # Then it needs no memory shared with other processes.
                _first(connection, "PRAGMA locking_mode = EXCLUSIVE")
            elif _setting(connection):
                return True
            mode = _first(connection, "PRAGMA journal_mode = DELETE")
        return str(mode).lower() == "wal"
    except Exception as error:
        # Opening the library will say what is wrong with it.
        default_log.log_exception(
            "A write-ahead log was left as it is.", error, "INFO", ("path", path)
        )
        return False


def begin(path: str, connection: Any) -> bool:
    """
    Turn the log on, unless this library can't have one or doesn't want one.

    Example:
        >>> begin("library.sqlite", driver.get_connection())  # doctest: +SKIP
        True


    :param path: The library's file.
    :param connection: A new connection from its driver, which the caller closes.
    :return: Whether there is a log now.
    :raises Exception: What SQLite says, for example while somebody is reading.
    """
    if not (drive_allows_log(path) and _setting(connection)):
        return False
    # Everybody waits for this, and it can be done later.
    _first(connection, "PRAGMA busy_timeout = 250")
    if str(_first(connection, "PRAGMA journal_mode = WAL")).lower() != "wal":
        return False
    try:
        # Some drives allow the switch and fail at the first use.
        for statement in ("BEGIN IMMEDIATE", "ROLLBACK"):
            list(connection.execute(statement))
    except Exception:
        _first(connection, "PRAGMA journal_mode = DELETE")
        raise
    return True


def end(path: str, db_type: str) -> bool:
    """
    Put everything in the library's one file again, before a Core gives it up.

    If someone else still has it open, the log stays, and works for them. SQLite removes
    the extra files when the last of them closes it.

    Example:
        >>> end("library.sqlite", "SQLite")  # doctest: +SKIP
        True


    :param path: The library's file.
    :param db_type: Its driver's name.
    :return: Whether the library has no log now.
    """
    try:
        if not Path(path).is_file():
            return True
        with _opened(path, db_type) as connection:
            mode = _first(connection, "PRAGMA journal_mode = DELETE")
        return str(mode).lower() != "wal"
    except Exception as error:
        default_log.log_exception(
            "The library keeps its write-ahead log.", error, "INFO", ("path", path)
        )
        return False


__all__ = [
    "DEFAULT_WRITE_AHEAD_LOG",
    "LOG_BYTES_KEPT",
    "WRITE_AHEAD_LOG_SETTING",
    "begin",
    "drive_allows_log",
    "end",
    "settle",
    "wanted",
]
