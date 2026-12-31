"""
Answer questions about a SQLite library in a process of their own.

A Core starts one or two of these beside itself, so that whoever browses or searches doesn't
wait for whoever edits. See ``dev-docs/core/reads-without-waiting.md``. The other side is
``core/catalogue_reader.py``.

A reader can't write, and each of its answers comes from one committed version of the library.
A request which would read outside its snapshot is refused, and the Core answers it. So is one
which goes wrong in any other way.

It reads requests from standard input and writes answers to standard output, both as pickles
from and to its own Core. It ends when standard input does, which is also what happens when its
Core dies.

Example:
    >>> sorted(name for name in reader_routes() if name.startswith("browse."))
    ['browse.categories', 'browse.category.items', 'browse.work', 'browse.works']
"""

from __future__ import annotations

import os
import pickle
import queue
import struct
import sys
import threading
from collections.abc import Callable
from contextlib import AbstractContextManager, nullcontext
from types import SimpleNamespace
from typing import IO, TYPE_CHECKING, Any, cast

if TYPE_CHECKING:
    from LiuXin_alpha.caches.read_cache import ReadCache
    from LiuXin_alpha.core.collaborators import CoreLibrary
    from LiuXin_alpha.core.program_endpoints.common import ReaderLane
    from LiuXin_alpha.core.services import CoreServices
    from LiuXin_alpha.databases.database import Database

type Handler = Callable[[Any, Any], object]

# How the process ends when it has had nothing to do for long enough.
IDLE_EXIT = 3

_LENGTH = struct.Struct(">Q")


def write_frame(stream: IO[bytes], value: object) -> None:
    """
    Send one value.

    Example:
        >>> import io
        >>> stream = io.BytesIO()
        >>> write_frame(stream, {"ready": True})
        >>> _ = stream.seek(0)
        >>> read_frame(stream), read_frame(stream)
        ({'ready': True}, None)


    :param stream: Binary stream to the other process.
    :param value: What to send.
    :return: None once it is on its way.
    """
    data = pickle.dumps(value, protocol=pickle.HIGHEST_PROTOCOL)
    stream.write(_LENGTH.pack(len(data)) + data)
    stream.flush()


def read_frame(stream: IO[bytes]) -> Any:
    """
    Receive one value.

    Example:
        >>> import io
        >>> read_frame(io.BytesIO(b"cut")) is None
        True


    :param stream: Binary stream from the other process.
    :return: The value, or None when the stream has ended.
    """
    header = stream.read(_LENGTH.size)
    if len(header) < _LENGTH.size:
        return None
    size = _LENGTH.unpack(header)[0]
    data = stream.read(size)
    return pickle.loads(data) if len(data) == size else None


class _Borrowed:
    """
    Lend a snapshot's connection to code which would otherwise open its own, and close it.

    Example:
        >>> import sqlite3
        >>> connection = sqlite3.connect(":memory:")
        >>> with _Borrowed(connection) as lent:
        ...     lent.close()
        >>> connection.execute("SELECT 1").fetchone()
        (1,)
    """

    def __init__(self, connection: Any) -> None:
        """
        Borrow a connection.

        Example:
            >>> _Borrowed("a connection").upper()
            'A CONNECTION'


        :param connection: The snapshot's connection, which its owner closes.
        :return: None.
        """
        vars(self)["_connection"] = connection

    def __getattr__(self, name: str) -> Any:
        """Pass on whatever isn't about the end of the connection or its transaction."""
        return getattr(vars(self)["_connection"], name)

    def __setattr__(self, name: str, value: object) -> None:
        """Pass on settings, such as how rows are made. They end with this request."""
        setattr(vars(self)["_connection"], name, value)

    def __enter__(self) -> _Borrowed:
        """Enter without starting anything."""
        return self

    def __exit__(self, *_problem: object) -> None:
        """Leave the transaction open. SQLite's own connections would commit it."""

    def _keep(self) -> None:
        """Do nothing, since the snapshot has to last until the request is answered."""

    close = commit = rollback = _keep


class _RouteCollector:
    """
    Stand in for a Core while its routes are registered, and keep those which readers answer.

    So a route is declared once, for both, with ``by_reader``.

    Example:
        >>> routes = _RouteCollector()
        >>> routes.register_query_handler("a", print, by_reader="pages", summary="A.")
        >>> routes.register_query_handler("b", print, summary="B.")
        >>> list(routes.handlers)
        ['a']
    """

    def __init__(self) -> None:
        """
        Start without any routes.

        Example:
            >>> _RouteCollector().handlers
            {}


        :return: None.
        """
        self.handlers: dict[str, Handler] = {}

    def register_query_handler(
        self,
        name: str,
        handler: Handler,
        *,
        by_reader: ReaderLane | None = None,
        **_description: object,
    ) -> None:
        """
        Keep a query which readers answer.

        Example:
            >>> _RouteCollector().register_query_handler("a", print)


        :param name: The route.
        :param handler: The function which Core calls for it too.
        :param by_reader: The kind of reader which answers it, or None.
        :param _description: What Core tells its clients about the route. Core has checked
            the payload before a reader sees it.
        :return: None.
        """
        if by_reader is not None:
            self.handlers[name] = handler

    def register_command_handler(
        self, name: str, handler: Handler, **_description: object
    ) -> None:
        """
        Leave out a command. Only Core writes.

        Example:
            >>> _RouteCollector().register_command_handler("a", print)


        :param name: The route.
        :param handler: Its function.
        :param _description: What Core tells its clients about it.
        :return: None.
        """


def reader_routes() -> dict[str, Handler]:
    """
    List the queries which a reader can answer, each with the function which Core uses too.

    Example:
        >>> "metadata.search" in reader_routes(), "storage.status" in reader_routes()
        (True, False)


    :return: Handlers by route.
    """
    from LiuXin_alpha.core.program_api import install_program_api
    from LiuXin_alpha.core.program_services import native_metadata

    collector = cast(Any, _RouteCollector())
    install_program_api(collector)
    native_metadata.install(collector)
    return cast("dict[str, Handler]", collector.handlers)


class _Runtime:
    """
    Give handlers the parts of a Core which they read the catalogue with.

    A handler which wants more, such as jobs or Stores, fails here, and Core answers.

    Example:
        >>> _Runtime(services).database is services.database  # doctest: +SKIP
        True
    """

    def __init__(self, services: CoreServices) -> None:
        """
        Offer the same names as ``CoreRuntime``.

        Example:
            >>> _Runtime(services)  # doctest: +SKIP


        :param services: Services over the reader's own database.
        :return: None.
        """
        self.services = services
        self.library = services.library
        self.database = services.database
        self.catalog = services.catalog
        self.read_source = services.read_source


class SnapshotReader:
    """
    Answer requests, each from one version of a library.

    Example:
        >>> reader = SnapshotReader("library.sqlite", "SQLite")  # doctest: +SKIP
        >>> reader.answer("browse.works", {"limit": 50})["result"]["total_count"]  # doctest: +SKIP
        100000
    """

    def __init__(self, path: str, db_type: str, cache_type: str | None = None) -> None:
        """
        Open a library for reading only.

        Example:
            >>> SnapshotReader("library.sqlite", "SQLite").stale  # doctest: +SKIP
            False


        :param path: The library's file.
        :param db_type: Its driver's name.
        :param cache_type: The metadata cache to keep, if any. It makes searches faster, and
            holds a copy of what they look at.
        :return: None.
        """
        from LiuXin_alpha.databases.connection_hooks import read_only_connections
        from LiuXin_alpha.databases.database import Database
        from LiuXin_alpha.databases.write_ahead_log import schema_version

        read_only_connections()
        # Taken first: a schema changed while we open is one we may have half read.
        self._schema = schema_version(path)
        self._routes = reader_routes()
        self.database: Database = Database(
            metadata={"database_path": path},
            db_type=db_type,
            create=False,
            backup=False,
            enable_storage_manager=False,
            enable_maintenance=False,
            repair_bootstrap_rows=False,
        )
        self._cache: ReadCache | None = None
        if cache_type is not None:
            from LiuXin_alpha.caches.cache import create_cache

            self._cache = create_cache(self.database, cache_type)
        self.stale = False
        self._snapshot: Any = None  # The connection of the request being answered.
        self._strayed = False
        self._runtime: _Runtime | None = None
        self._runtime_version: int | None = None
        # From here on, nothing may read except through the snapshot of a request.
        self._driver: Any = self.database.driver
        self._primary: Any = self._driver.conn
        self._connect = self._driver.get_connection
        self._driver.get_connection = self._open
        self._primary.set_trace_callback(self._used_primary)

    def _open(self) -> Any:
        """
        Open a connection for the snapshot of a request, or lend out the one it has.

        Example:
            >>> reader._open()  # doctest: +SKIP


        :return: A connection which its caller may close.
        """
        return self._connect() if self._snapshot is None else _Borrowed(self._snapshot)

    def _used_primary(self, _statement: str) -> None:
        """
        Notice a request which uses the connection that stays open.

        Example:
            >>> reader._used_primary("SELECT 1")  # doctest: +SKIP


        :param _statement: The SQL, which doesn't matter.
        :return: None.
        """
        self._strayed = self._strayed or self._snapshot is not None

    def _latest_version(self) -> int:
        """
        Read a number which changes whenever anyone commits to the library.

        Example:
            >>> reader._latest_version() == reader._latest_version()  # doctest: +SKIP
            True


        :return: SQLite's ``data_version``, as the connection that stays open sees it.
        """
        return int(self._primary.execute("PRAGMA data_version").fetchone()[0])

    def _runtime_for(self, before: int, after: int) -> _Runtime:
        """
        Give handlers services which remember nothing older than the open snapshot.

        A Catalog and the other services keep some of what they read, such as the custom
        fields. In a Core its own commands refresh them, but no command runs here. So they are
        made anew whenever something was committed. The cache is kept, since it catches up.

        Example:
            >>> reader._runtime_for(7, 7) is reader._runtime_for(7, 7)  # doctest: +SKIP
            True


        :param before: The version just before the snapshot began.
        :param after: The version just after. If it is still the one which the services were
            made for, nobody has committed since, and so the snapshot is of that version.
        :return: The stand-in for a Core.
        """
        from LiuXin_alpha.core.services import CoreServices

        if self._runtime is None or self._runtime_version != after:
            library = cast(
                "CoreLibrary", SimpleNamespace(database=self.database, db=self.database)
            )
            self._runtime = _Runtime(
                CoreServices(
                    library=library, cache=self._cache, enable_maintenance=False
                )
            )
            self._runtime_version = before
        return self._runtime

    def answer(self, name: str, payload: Any) -> dict[str, Any]:
        """
        Answer one request.

        Example:
            >>> reader.answer("browse.works", {"limit": "many"})  # doctest: +SKIP
            {'refused': 'CoreDispatchError'}


        :param name: One of ``reader_routes``.
        :param payload: The query's payload, already checked by Core.
        :return: The result as Core would send it, or why there is none. Core then answers
            by itself, so every error is its own.
        """
        from LiuXin_alpha.core.wire import to_wire

        try:
            result = self._read(name, payload)
            # Whatever still holds the main connection may have read another version.
            if self._strayed:
                return {"refused": "it read outside its snapshot"}
            if self.stale:
                return {"refused": "the library's tables have changed", "stale": True}
            return {"result": to_wire(result)}
        except Exception as error:
            return {"refused": type(error).__name__}

    def _read(self, name: str, payload: Any) -> object:
        """
        Run a query's handler inside a snapshot of its own.

        Example:
            >>> reader._read("browse.categories", {})  # doctest: +SKIP


        :param name: One of ``reader_routes``.
        :param payload: The query's payload.
        :return: What the handler returned, or None if the tables have changed.
        """
        from LiuXin_alpha.core.queries import CoreQuery

        self._strayed = False
        before = self._latest_version()
        macros: Any = self.database.macros
        with macros.read_transaction() as connection:
            # The first read is what fixes the version which this transaction sees.
            schema = connection.execute("PRAGMA schema_version").fetchone()
            if schema is None or int(schema[0]) != self._schema:
                self.stale = True
                return None
            after = self._latest_version()

            def join() -> AbstractContextManager[Any]:
                """Let a handler which wants a snapshot of its own share this one."""
                return nullcontext(connection)

            # The driver asks its main connection what the tables look like. For now that is
            # the snapshot's, so those answers belong to the same version.
            self._driver.conn = connection
            macros.read_transaction = join
            self._snapshot = connection
            try:
                if self._cache is not None:
                    self._cache.follow_snapshot()
                runtime = self._runtime_for(before, after)
                return self._routes[name](runtime, CoreQuery(name, payload))
            finally:
                self._snapshot = None
                del macros.read_transaction
                self._driver.conn = self._primary


def main() -> None:
    """
    Serve one Core until it closes the pipe.

    Example:
        python -m LiuXin_alpha.core.reader_process


    :return: None; the process normally ends inside.
    """
    answers = os.fdopen(os.dup(sys.stdout.fileno()), "wb")
    # Anything which prints must not end up among the answers.
    os.dup2(sys.stderr.fileno(), sys.stdout.fileno())
    requests: queue.SimpleQueue[Any] = queue.SimpleQueue()

    def listen() -> None:
        """Leave at once when Core does, even in the middle of an answer."""
        while (frame := read_frame(sys.stdin.buffer)) is not None:
            requests.put(frame)
        os._exit(0)

    threading.Thread(target=listen, name="liuxin-reader-listen", daemon=True).start()
    try:
        options = requests.get()
        idle_seconds = options.pop("idle_seconds", None)
        reader = SnapshotReader(**options)
    except Exception as error:
        write_frame(answers, {"failed": f"{type(error).__name__}: {error}"})
        os._exit(1)
    write_frame(answers, {"ready": os.getpid()})
    while not reader.stale:
        try:
            name, payload = requests.get(timeout=idle_seconds)
        except queue.Empty:
            os._exit(IDLE_EXIT)
        write_frame(answers, reader.answer(name, payload))
    os._exit(0)


if __name__ == "__main__":
    main()
