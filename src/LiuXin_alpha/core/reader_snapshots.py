"""
Show a reader process one version of a library at a time, on either database.

A reader answers each request from a single snapshot, and needs to know two things about it:
whether the library's tables still look as they did when the reader opened it, and whether
anybody has committed since the last request. SQLite and PostgreSQL say so in different ways.
Everything else about readers is the same for both; see ``core/reader_process.py``.

Example:
    >>> snapshots_for("PostgreSQL") is PostgresSnapshots, snapshots_for("SQLite") is SQLiteSnapshots
    (True, True)
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, NamedTuple, Protocol


# No reader is given longer than this for an answer; see ANSWER_SECONDS in catalogue_reader.
LONGEST_STATEMENT_SECONDS = 600


class Version(NamedTuple):
    """
    Describe what a snapshot sees.

    Example:
        >>> seen = Version(tables="12", now="7", since="6")
        >>> seen.now == "6"  # What was remembered at 6 may be out of date.
        False


    :ivar tables: Changes whenever a table, view or column does.
    :ivar now: Whatever was remembered under this very name is still right.
    :ivar since: The name to remember new things under.
    """

    tables: str
    now: str
    since: str


class Snapshots(Protocol):
    """
    Say what a reader has to ask of its database.

    Example:
        ``SQLiteSnapshots`` and ``PostgresSnapshots`` do.
    """

    tables: str

    def __init__(self, metadata: Mapping[str, Any]) -> None:
        """Look at the tables before the library is opened, since they may change meanwhile."""

    def attach(self, driver: Any) -> None:
        """Take over an open driver's main connection."""

    def connect(self) -> Any:
        """Give a connection for the next request's snapshot."""

    def before(self) -> None:
        """Prepare for a snapshot which is about to begin."""

    def look(self, connection: Any) -> Version:
        """Read which version a snapshot sees. This has to be its first read."""

    def answering(self, connection: Any | None) -> None:
        """Hear which snapshot a request is reading from, or None once it has finished."""

    @property
    def strayed(self) -> bool:
        """Tell whether the last request may have read any other version."""

    @property
    def broken(self) -> bool:
        """Tell whether this process can't read the library any more."""


class SQLiteSnapshots:
    """
    Read versions of a SQLite library which has a write-ahead log.

    Each request gets a connection of its own, which costs little. The one which stays open
    only counts other people's commits.

    Example:
        >>> SQLiteSnapshots({"database_path": "library.sqlite"}).tables  # doctest: +SKIP
        '412'
    """

    broken = False

    def __init__(self, metadata: Mapping[str, Any]) -> None:
        """
        Read the number which SQLite changes with every table.

        Example:
            >>> SQLiteSnapshots({"database_path": "library.sqlite"})  # doctest: +SKIP


        :param metadata: The library's connection metadata.
        :return: None.
        """
        from LiuXin_alpha.databases.write_ahead_log import schema_version

        self.tables = str(schema_version(str(metadata["database_path"])))
        self.strayed = False
        self._answering = False
        self._before = ""

    def attach(self, driver: Any) -> None:
        """
        Watch the main connection. Nothing may read through it while a request runs.

        Example:
            >>> snapshots.attach(database.driver)  # doctest: +SKIP


        :param driver: The library's open driver.
        :return: None.
        """
        self._primary = driver.conn
        self.connect = driver.get_connection
        self._primary.set_trace_callback(self._used_primary)

    def _used_primary(self, _statement: str) -> None:
        """
        Notice a request which uses the connection that stays open.

        Example:
            >>> snapshots._used_primary("SELECT 1")  # doctest: +SKIP


        :param _statement: The SQL, which doesn't matter.
        :return: None.
        """
        self.strayed = self.strayed or self._answering

    def _commits(self) -> str:
        """
        Read a number which changes whenever anybody else commits.

        Example:
            >>> snapshots._commits() == snapshots._commits()  # doctest: +SKIP
            True


        :return: SQLite's ``data_version``, as the connection that stays open sees it.
        """
        return str(self._primary.execute("PRAGMA data_version").fetchone()[0])

    def before(self) -> None:
        """
        Count commits just before the snapshot, which may then turn out to be newer.

        Example:
            >>> snapshots.before()  # doctest: +SKIP


        :return: None.
        """
        self._before = self._commits()

    def look(self, connection: Any) -> Version:
        """
        Read the version. A snapshot begins with its first read, which is this one.

        If nobody has committed between the counts before and after it, both are the
        snapshot's. Otherwise only the older one is safe to remember things under.

        Example:
            >>> snapshots.look(connection)  # doctest: +SKIP
            Version(tables='412', now='9', since='9')


        :param connection: The snapshot's connection.
        :return: What it sees.
        """
        tables = str(connection.execute("PRAGMA schema_version").fetchone()[0])
        return Version(tables, now=self._commits(), since=self._before)

    def answering(self, connection: Any | None) -> None:
        """
        Remember whether a request is running.

        Example:
            >>> snapshots.answering(None)  # doctest: +SKIP


        :param connection: Its snapshot's connection, or None after it.
        :return: None.
        """
        if connection is not None:
            self.strayed = False
        self._answering = connection is not None


class PostgresSnapshots:
    """
    Read versions of a PostgreSQL library.

    Connecting takes longer than most requests. So there is one connection, which every
    request uses in turn, and nothing else to stray to.

    Example:
        >>> PostgresSnapshots({"postgres_service": "library"}).tables  # doctest: +SKIP
        '6174dafdf793d033bfd89090b541106e'
    """

    strayed = False

    def __init__(self, metadata: Mapping[str, Any]) -> None:
        """
        Take the fingerprint of tables and columns which Core uses too.

        Example:
            >>> PostgresSnapshots({"postgres_service": "library"})  # doctest: +SKIP


        :param metadata: The library's connection metadata.
        :return: None.
        """
        from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.databasedriver import (
            DatabaseDriver,
        )

        probe = DatabaseDriver(metadata, set_conn=False)
        self.tables = str(probe.direct_get_schema_version())
        self._driver: Any = probe
        self._seen = ""

    def attach(self, driver: Any) -> None:
        """
        Keep the main connection for all requests, and let the driver trust what it knows.

        Example:
            >>> snapshots.attach(database.driver)  # doctest: +SKIP


        :param driver: The library's open driver.
        :return: None.
        """
        self._driver = driver
        self._connection = driver.conn
        # Opening the library has read through it, which began a transaction.
        self._connection.rollback()
        self._give_up_with_us()

    def _give_up_with_us(self) -> None:
        """
        Have the server end a search whose reader was killed because it took too long.

        By itself it would only notice when it has something to send. Not every server can
        look out for that, so there is a limit as well.

        Example:
            >>> snapshots._give_up_with_us()  # doctest: +SKIP


        :return: None.
        """
        for setting in (
            f"statement_timeout TO {LONGEST_STATEMENT_SECONDS * 1000}",
            "client_connection_check_interval TO 2000",
        ):
            try:
                self._connection.execute(f"SET {setting}").close()
                self._connection.commit()
            except Exception:
                self._connection.rollback()

    def connect(self) -> Any:
        """
        Lend the one connection. Whoever closes it only gives it back.

        Example:
            >>> snapshots.connect()  # doctest: +SKIP


        :return: The connection, whose transactions its borrower does end.
        """
        return KeptOpen(self._connection)

    def before(self) -> None:
        """
        Do nothing: a snapshot here has a name of its own.

        Example:
            >>> snapshots.before()  # doctest: +SKIP


        :return: None.
        """

    def look(self, connection: Any) -> Version:
        """
        Read the snapshot's own name, which lists the transactions it can't see.

        Tables are only looked at again when the name is new, because changing one is a
        transaction like any other.

        Example:
            >>> snapshots.look(connection).now  # doctest: +SKIP
            '1201:1201:'


        :param connection: The snapshot's connection, in its repeatable-read transaction.
        :return: What it sees.
        """
        with connection.execute("SELECT pg_current_snapshot()::text") as cursor:
            name = str(tuple(cursor.fetchone())[0])
        if name != self._seen:
            self._known(None)
            tables = str(self._driver.direct_get_schema_version())
            if tables != self.tables:
                return Version(tables, now=name, since=name)
            self._known(tables)
            self._seen = name
        return Version(self.tables, now=name, since=name)

    def _known(self, tables: str | None) -> None:
        """
        Tell the driver the tables' fingerprint, which it otherwise asks for every time.

        Example:
            >>> snapshots._known(None)  # doctest: +SKIP


        :param tables: The fingerprint, or None to have it read again.
        :return: None.
        """
        self._driver._schema_read_version.set(None if tables is None else (tables,))

    def answering(self, connection: Any | None) -> None:
        """
        Do nothing: a request can't use any other connection.

        Example:
            >>> snapshots.answering(None)  # doctest: +SKIP


        :param connection: Its snapshot's connection, or None after it.
        :return: None.
        """

    @property
    def broken(self) -> bool:
        """
        Tell whether the server has hung up.

        Example:
            >>> snapshots.broken  # doctest: +SKIP
            False


        :return: True if only a new process can read the library.
        """
        return bool(self._connection.raw_connection.closed)


class _Lent:
    """
    Pass everything on to a connection which somebody else looks after.

    Example:
        >>> _Lent("a connection").upper()
        'A CONNECTION'
    """

    def __init__(self, connection: Any) -> None:
        """
        Borrow a connection.

        Example:
            >>> _Lent("a connection").title()
            'A Connection'


        :param connection: The connection, which its owner closes.
        :return: None.
        """
        vars(self)["_connection"] = connection

    def __getattr__(self, name: str) -> Any:
        """Pass on whatever isn't about the end of the connection."""
        return getattr(vars(self)["_connection"], name)

    def __setattr__(self, name: str, value: object) -> None:
        """Pass on settings, such as how rows are made."""
        setattr(vars(self)["_connection"], name, value)

    def __enter__(self) -> _Lent:
        """Enter without starting anything."""
        return self

    def __exit__(self, *_problem: object) -> None:
        """Leave without ending anything."""

    def close(self) -> None:
        """Give it back."""


class KeptOpen(_Lent):
    """
    Lend a connection from one request to the next, for each to have its transaction.

    Example:
        >>> import sqlite3
        >>> connection = sqlite3.connect(":memory:")
        >>> KeptOpen(connection).close()
        >>> connection.execute("SELECT 1").fetchone()
        (1,)
    """


class Borrowed(_Lent):
    """
    Lend a request's snapshot to code which would otherwise open its own, and end it.

    Example:
        >>> import sqlite3
        >>> connection = sqlite3.connect(":memory:")
        >>> _ = connection.execute("CREATE TABLE a (b)"), connection.execute("INSERT INTO a VALUES (1)")
        >>> with Borrowed(connection) as lent:
        ...     lent.commit()
        >>> connection.in_transaction
        True
    """

    def commit(self) -> None:
        """Do nothing, since the snapshot has to last until the request is answered."""

    def rollback(self) -> None:
        """Do nothing, for the same reason."""


def snapshots_for(db_type: str) -> type[SQLiteSnapshots] | type[PostgresSnapshots]:
    """
    Choose how to read a library's versions.

    Example:
        >>> snapshots_for("SQLite_apsw").__name__
        'SQLiteSnapshots'


    :param db_type: The library's driver.
    :return: The class for it.
    """
    from LiuXin_alpha.core.connections import is_sqlite

    return SQLiteSnapshots if is_sqlite(db_type) else PostgresSnapshots
