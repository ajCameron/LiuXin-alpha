"""Notice when Core's own work uses its library without holding Core's lock.

Every thread shares Core's connection to the library, so a statement which runs without
the lock can land in the middle of somebody else's transaction. Such a mistake hardly ever
shows by itself, which is why the tests of Core look at each statement.

Reading without the lock is fine on a connection of one's own, which is how the files are
counted for a status. Changing anything is not.
"""

from __future__ import annotations

import sys
from collections.abc import Iterator
from contextlib import contextmanager

from LiuXin_alpha.databases import connection_hooks

# Work which Core does for a client or a job goes through one of these.
CORE_WORK = (
    "LiuXin_alpha/core/runtime.py",
    "LiuXin_alpha/core/factory.py",
    "LiuXin_alpha/jobs/worker.py",
)
# While these run, nobody else has the library yet, or any longer.
ALONE = {"__init__", "shutdown", "_cleanup_runtime"}
# These change nothing by themselves.
READS = ("SELECT", "WITH", "PRAGMA", "EXPLAIN", "BEGIN", "COMMIT", "ROLLBACK")
READS += ("SAVEPOINT", "RELEASE")


def unlocked_work(connection: object, sql: str) -> tuple[str, ...]:
    """
    Tell where Core is using a connection without its lock.

    Example:
        >>> unlocked_work(object(), "SELECT 1")
        ()


    :param connection: The connection which is about to run a statement.
    :param sql: The statement.
    :return: The callers, innermost first, or nothing if all is well.
    """
    owner = getattr(connection, "_liuxin_core_owner", None)
    runtime = owner.runtime() if owner is not None and owner.runtime else None
    owned = getattr(getattr(runtime, "_command_lock", None), "_is_owned", None)
    if owned is None or owned():
        # Nobody has a Core with this library yet, or a test replaced its lock.
        return ()
    shared = getattr(getattr(runtime.database, "driver", None), "conn", None)
    if connection is not shared and sql.lstrip("( \n\t").upper().startswith(READS):
        return ()
    callers: list[str] = []
    core = asked = False
    frame = sys._getframe(2)
    while frame is not None:
        name = frame.f_code.co_filename.replace("\\", "/")
        if not asked and "LiuXin_alpha/databases/" not in name:
            asked = True
            if "/tests/" in name:
                # The test looks for itself, in the middle of something.
                return ()
        if name.endswith(CORE_WORK):
            if frame.f_code.co_name in ALONE:
                return ()
            core = True
        if "LiuXin_alpha/" in name:
            place = name.rpartition("LiuXin_alpha/")[2]
            callers.append(f"{place}:{frame.f_lineno} {frame.f_code.co_name}")
        frame = frame.f_back
    return tuple(callers[:12]) if core else ()


@contextmanager
def watching() -> Iterator[dict[tuple[str, ...], str]]:
    """
    Collect what is run without the lock in this process.

    Example:
        >>> with watching() as found:
        ...     pass
        >>> found
        {}


    :return: Context with the callers found so far, and the first statement of each.
    """
    found: dict[tuple[str, ...], str] = {}
    real = connection_hooks.before_statement

    def before_statement(connection: object, sql: str) -> None:
        """Look at who is asking, then do what is always done."""
        callers = unlocked_work(connection, sql)
        if callers:
            found.setdefault(callers, sql)
        real(connection, sql)

    connection_hooks.before_statement = before_statement
    try:
        yield found
    finally:
        connection_hooks.before_statement = real


__all__ = ["unlocked_work", "watching"]
