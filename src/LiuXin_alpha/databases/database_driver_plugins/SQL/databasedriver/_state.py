"""Type sibling calls in SQL driver mixins without constructing a backend.

Concrete backends compose these partial implementations. The canonical driver
API is checked by signature-parity tests; partial mixins remain usable with
explicit collaborators and do not become abstract driver implementations.
"""

from __future__ import annotations

import threading
from collections.abc import Callable
from functools import wraps
from typing import TYPE_CHECKING, cast, Any

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.api.database.driver import DatabaseDriverAPI
    from LiuXin_alpha.databases.api.database_api import DatabaseAPI
    from LiuXin_alpha_plugins.api.database.driver_types import SQLConnection


def guards_schema_caches[**P, R](method: Callable[P, R]) -> Callable[P, R]:
    """Let one thread at a time check, clear or rebuild a driver's schema caches.

    The caches are several attributes which must change together. Threads share a
    driver even under Core, whose worker publishes into the owner's driver while
    in-process callers use its facades directly. The lock is per driver, reentrant,
    and taken last: a guarded method must not wait for a catalogue or Core lock.
    """

    @wraps(method)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> R:
        # setdefault is atomic, and hosts need not run a mixin constructor.
        with vars(args[0]).setdefault("_schema_cache_lock", threading.RLock()):
            return method(*args, **kwargs)

    return guarded


class SQLDriverMixinState:
    """Expose the complete driver's operations at the composition boundary."""

    db: DatabaseAPI | None
    conn: SQLConnection | None
    tables: list[str] | None
    tables_and_columns: dict[str, list[str]] | None
    categorized_tables: dict[str, list[str]] | None
    all_column_names: set[str]
    locations: dict[str, Any] | None


@guards_schema_caches
def drop_schema_caches(host: SQLDriverMixinState) -> None:
    """Forget table and column lists without interrupting another thread's rebuild."""
    host.tables = None
    host.tables_and_columns = None


def driver_operations(host: object) -> DatabaseDriverAPI[DatabaseAPI]:
    """Type sibling operations supplied by a composed driver or partial test host.

    A function also supports unbound mixin helpers called with a structural host;
    it does not require that host to inherit this state class.
    """
    return cast("DatabaseDriverAPI[DatabaseAPI]", host)
