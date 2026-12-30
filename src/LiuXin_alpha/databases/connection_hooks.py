"""Run connection-owned work before a transaction or savepoint completes.

Connections without an installed hook keep their existing behavior. The hook
must use the supplied transaction and must never commit it independently.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from contextvars import ContextVar
from functools import lru_cache
from types import TracebackType
from typing import Any, Literal, Protocol, Self, overload
from weakref import WeakSet

from LiuXin_alpha_plugins.api.database.driver_types import QueryConnection
from LiuXin_alpha.databases.sqlite_values import encode_sqlite_parameters


class _IndexedParameters(Protocol):
    """Native SQLite also accepts indexed bindings without sequence inheritance."""

    def __len__(self) -> int:
        """
        Report the number of indexed SQLite bindings.

        Example:
            >>> count = len(parameters)  # doctest: +SKIP


        :return: The binding count used by native SQLite sequence access.
        """
        ...

    def __getitem__(self, index: int, /) -> Any:
        """
        Read one positional binding without requiring Sequence inheritance.

        Example:
            >>> first = parameters[0]  # doctest: +SKIP


        :param index: Zero-based binding position.
        :return: The parameter value at that position.
        """
        ...


# Lets the application that owns a catalogue fence each new server connection before
# any catalogue work, without this layer knowing who the owner is.
_issue_fence: ContextVar[Callable[[Any], Any] | None] = ContextVar(
    "database_connection_fence", default=None
)


@contextmanager
def connection_fence(fence: Callable[[Any], Any] | None) -> Iterator[None]:
    """Apply one fence to server connections opened in this context."""
    token = _issue_fence.set(fence)
    try:
        yield
    finally:
        _issue_fence.reset(token)


def issue_connection[ConnectionT](connection: ConnectionT) -> ConnectionT:
    """Return a new idle connection, admitted by the owner's fence when one applies."""
    fence = _issue_fence.get()
    if fence is not None:
        fence(connection)
    return connection


# Set once, in a process which only reads.
_read_only = False


def read_only_connections() -> None:
    """Make every SQLite connection which this process opens from now on refuse to write."""
    global _read_only
    _read_only = True


def opens_read_only() -> bool:
    """Tell a driver whether to refuse writes, and to leave repairs to somebody else."""
    return _read_only


type SQLiteParameters = _IndexedParameters | Mapping[str, Any]


def connection_closed(connection: object) -> None:
    """Release driver tracking only after the native handle closes successfully."""
    callback = vars(connection).pop("_liuxin_on_close", None)
    if callback is not None:
        callback(connection)


def flush_connection_work(connection: object) -> None:
    """Flush an explicitly installed hook without probing dynamic mock attributes."""
    try:
        hook = vars(connection).get("_liuxin_before_completion")
    except TypeError:
        return
    owner_check = vars(connection).get("_liuxin_core_before_completion")
    if owner_check is not None:
        owner_check()
    if hook is not None:
        hook(connection)
    if owner_check is not None:
        owner_check()


def before_statement(connection: object, sql: str) -> None:
    """Run an optional boundary hook before executing SQL, never inside a trigger."""
    if vars(connection).get("_liuxin_transaction_control", False):
        return
    hook = vars(connection).get("_liuxin_before_statement")
    if hook is not None:
        hook(connection, sql)


def execute_transaction_control(connection: QueryConnection, sql: str) -> None:
    """Execute scope-owned controls after the scope's explicit completion check.

    In particular, releasing a rolled-back savepoint must not dispatch unrelated
    outer obligations during exception cleanup.
    """
    try:
        attributes = vars(connection)
    except TypeError:
        connection.execute(sql)
        return
    previous = attributes.get("_liuxin_transaction_control", False)
    attributes["_liuxin_transaction_control"] = True
    try:
        connection.execute(sql)
    finally:
        attributes["_liuxin_transaction_control"] = previous


class SQLiteCompletionCursor(sqlite3.Cursor):
    """Keep cursor SQL on the same maintenance boundaries as connection SQL."""

    def __init__(self, connection: sqlite3.Connection) -> None:
        """Track owned statements weakly so closing a connection finalizes them."""
        super().__init__(connection)
        if isinstance(connection, SQLiteCompletionConnection):
            connection._owned_cursors.add(self)

    def close(self) -> None:
        """Finalize the native statement before releasing its owner registration."""
        super().close()
        if isinstance(self.connection, SQLiteCompletionConnection):
            self.connection._owned_cursors.discard(self)

    def execute(self, sql: str, parameters: SQLiteParameters = ()) -> Self:
        """Prepare the connection before one statement."""
        before_statement(self.connection, sql)
        return super().execute(sql, encode_sqlite_parameters(parameters))

    def executemany(self, sql: str, parameters: Iterable[SQLiteParameters]) -> Self:
        """
        Run the statement boundary hook once before executing the batch.

        Encode each parameter set as it is consumed by SQLite. Transaction policy
        belongs to the connection; this method does not create an atomic batch scope.

        Example:
            >>> cursor.executemany("INSERT INTO example(id) VALUES (?)", [(1,), (2,)])  # doctest: +SKIP


        :param sql: Single statement accepted by sqlite3.executemany.
        :param parameters: Iterable of indexed or named binding sets.
        :return: This cursor after batch execution.
        """
        before_statement(self.connection, sql)
        return super().executemany(sql, (encode_sqlite_parameters(row) for row in parameters))

    def executescript(self, sql: str) -> Self:
        """Keep installed-maintenance scripts atomic without an implicit pre-commit."""
        if vars(self.connection).get("_liuxin_before_completion") is not None:
            # An attached but uninstalled runtime must not change old script APIs.
            installed = sqlite3.Connection.execute(
                self.connection,
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='maintenance_metadata'",
            ).fetchone()
            if installed:
                from LiuXin_alpha.databases.sql_statements import (
                    statement_keyword,
                )
                from LiuXin_alpha.databases.transactions import (
                    transaction_active,
                    transaction_scope,
                )

                statements, start = [], 0
                for position, character in enumerate(sql):
                    if character == ";" and sqlite3.complete_statement(
                        sql[start : position + 1]
                    ):
                        statements.append(sql[start : position + 1])
                        start = position + 1
                if sql[start:].strip():
                    statements.append(sql[start:])
                if any(
                    statement_keyword(statement)
                    in {
                        "BEGIN", "COMMIT", "END", "ROLLBACK", "SAVEPOINT", "RELEASE",
                        "PRAGMA", "VACUUM", "ATTACH", "DETACH",
                    }
                    for statement in statements
                ):
                    raise RuntimeError(
                        "Maintenance scripts cannot contain transaction controls or "
                        "connection commands (PRAGMA, VACUUM, ATTACH, DETACH); "
                        "run those explicitly outside the maintained script"
                    )
                with transaction_scope(
                    self.connection,
                    owns_transaction=not transaction_active(self.connection),
                ):
                    for statement in statements:
                        self.execute(statement)
                return self
        super().executescript(sql)
        return self


@lru_cache(maxsize=64)
def _completion_cursor_factory(factory: object) -> type[SQLiteCompletionCursor]:
    """Preserve custom cursor behavior behind the connection's boundary hooks.

    Wrap from creation, including before maintenance installation. Otherwise an
    older cursor could later commit an installed catalogue without completion.
    """
    if not isinstance(factory, type) or not issubclass(factory, sqlite3.Cursor):
        raise TypeError("Cursor factories must be sqlite3.Cursor subclasses")
    if issubclass(factory, SQLiteCompletionCursor):
        return factory
    if factory is sqlite3.Cursor:
        return SQLiteCompletionCursor
    return type(f"Completion{factory.__name__}", (SQLiteCompletionCursor, factory), {})


class SQLiteCompletionConnection(sqlite3.Connection):
    """Include required connection work in native SQLite commit/context handling."""

    @property
    def _owned_cursors(self) -> WeakSet[sqlite3.Cursor]:
        """Retain no cursor solely for bookkeeping, including custom factories."""
        if "_liuxin_cursors" not in vars(self):
            self._liuxin_cursors: WeakSet[sqlite3.Cursor] = WeakSet()
        return self._liuxin_cursors

    def __setattr__(self, name: str, value: object) -> None:
        """Keep settings that implicitly commit inside the completion boundary."""
        completes = (name == "autocommit" and value is True) or (
            name == "isolation_level"
            and value is None
            and getattr(self, "autocommit", None) is not True
        )
        if (
            completes
            and vars(self).get("_liuxin_before_completion") is not None
            and self.in_transaction
        ):
            try:
                flush_connection_work(self)
            except BaseException:
                super().rollback()
                # With autocommit=True, native rollback() is a no-op even for
                # an explicitly opened transaction. The setter would commit it.
                if getattr(self, "autocommit", None) is True and self.in_transaction:
                    super().execute("ROLLBACK").close()
                raise
        super().__setattr__(name, value)

    @overload
    def cursor(self, factory: None = None) -> SQLiteCompletionCursor: ...

    @overload
    def cursor[CursorT: sqlite3.Cursor](
        self, factory: Callable[[sqlite3.Connection], CursorT]
    ) -> CursorT: ...

    def cursor(
        self,
        factory: Callable[[sqlite3.Connection], sqlite3.Cursor]
        | None = SQLiteCompletionCursor,
    ) -> sqlite3.Cursor:
        """
        Allocate a cursor that honors statement and transaction-completion hooks.

        A supplied factory must be a sqlite3.Cursor subclass, even though the native
        signature also describes callable factories. Wrap that class when needed to
        preserve its behavior behind the hooks. The caller closes the cursor; the
        connection also tracks live cursors weakly for shutdown.

        Example:
            >>> connection = SQLiteCompletionConnection(":memory:")
            >>> cursor = connection.cursor()
            >>> isinstance(cursor, SQLiteCompletionCursor)
            True
            >>> cursor.close()
            >>> connection.close()


        :param factory: sqlite3.Cursor subclass, or None for the completion-aware
            default.
        :return: A new cursor owned by the caller.
        :raises TypeError: factory is not a sqlite3.Cursor subclass.
        """
        return super().cursor(
            _completion_cursor_factory(
                SQLiteCompletionCursor if factory is None else factory
            )
        )

    def execute(
        self, sql: str, parameters: SQLiteParameters = ()
    ) -> SQLiteCompletionCursor:
        """Execute through the same hooks as explicitly created cursors."""
        return self.cursor().execute(sql, parameters)

    def executemany(
        self, sql: str, parameters: Iterable[SQLiteParameters]
    ) -> SQLiteCompletionCursor:
        """Execute a batch through the same hooks as explicitly created cursors."""
        return self.cursor().executemany(sql, parameters)

    def executescript(self, sql: str) -> SQLiteCompletionCursor:
        """Delegate scripts to the cursor's explicit transaction safeguard."""
        return self.cursor().executescript(sql)

    def commit(self) -> None:
        """Commit only after required effects succeed; otherwise roll back the unit."""
        try:
            flush_connection_work(self)
        except BaseException:
            super().rollback()
            raise
        super().commit()

    def close(self) -> None:
        """Finalize owned cursors, then close without committing pending writes."""
        for cursor in tuple(self._owned_cursors):
            cursor.close()
        super().close()
        connection_closed(self)

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]:
        """Keep hook failures inside the native transaction's rollback boundary."""
        if exc_type is None:
            try:
                flush_connection_work(self)
            except BaseException as error:
                super().__exit__(type(error), error, error.__traceback__)
                raise
        return super().__exit__(exc_type, exc, tb)
