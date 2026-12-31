"""
Answer questions about a library in a process of their own.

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
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager, nullcontext
from types import SimpleNamespace
from typing import IO, TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.reader_snapshots import (
    Borrowed,
    Snapshots,
    Version,
    snapshots_for,
)

if TYPE_CHECKING:
    from LiuXin_alpha.caches.read_cache import ReadCache
    from LiuXin_alpha.core.collaborators import CoreLibrary
    from LiuXin_alpha.core.program_endpoints.common import ReaderLane
    from LiuXin_alpha.core.services import CoreServices
    from LiuXin_alpha.databases.database import Database

type Handler = Callable[[Any, Any], object]

# How the process ends when it has had nothing to do for long enough.
IDLE_EXIT = 3
# How often to try to open a library whose tables keep changing meanwhile.
OPENINGS = 5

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
        >>> reader = SnapshotReader({"database_path": "library.sqlite"}, "SQLite")  # doctest: +SKIP
        >>> reader.answer("browse.works", {"limit": 50})["result"]["total_count"]  # doctest: +SKIP
        100000
    """

    def __init__(
        self, metadata: Mapping[str, Any], db_type: str, cache_type: str | None = None
    ) -> None:
        """
        Open a library for reading only.

        Example:
            >>> SnapshotReader({"database_path": "library.sqlite"}, "SQLite").stale  # doctest: +SKIP
            False


        :param metadata: How to connect to the library: its file, or its server and schema.
        :param db_type: Its driver's name.
        :param cache_type: The metadata cache to keep, if any. It makes searches faster, and
            holds a copy of what they look at.
        :return: None.
        """
        from LiuXin_alpha.databases.connection_hooks import read_only_connections
        from LiuXin_alpha.databases.database import Database

        read_only_connections()
        # Taken first: a schema changed while we open is one we may have half read.
        self._snapshots: Snapshots = snapshots_for(db_type)(metadata)
        self._routes = reader_routes()
        self.database: Database = Database(
            metadata=dict(metadata),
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
        self._runtime: _Runtime | None = None
        self._runtime_version: str | None = None
        # From here on, nothing may read except through the snapshot of a request.
        self._driver: Any = self.database.driver
        self._primary: Any = self._driver.conn
        self._snapshots.attach(self._driver)
        self._driver.get_connection = self._open
        self.database.macros._macro_invalidate = lambda: None

    def _open(self) -> Any:
        """
        Open a connection for the snapshot of a request, or lend out the one it has.

        Example:
            >>> reader._open()  # doctest: +SKIP


        :return: A connection which its caller may close.
        """
        if self._snapshot is None:
            return self._snapshots.connect()
        return Borrowed(self._snapshot)

    def _runtime_for(self, seen: Version) -> _Runtime:
        """
        Give handlers services which remember nothing older than the open snapshot.

        A Catalog and the other services keep some of what they read, such as the custom
        fields. In a Core its own commands refresh them, but no command runs here. So they are
        made anew whenever something was committed. The cache is kept, since it catches up.

        Example:
            >>> reader._runtime_for(seen) is reader._runtime_for(seen)  # doctest: +SKIP
            True


        :param seen: What the open snapshot sees.
        :return: The stand-in for a Core.
        """
        from LiuXin_alpha.core.services import CoreServices

        if self._runtime is None or self._runtime_version != seen.now:
            library = cast(
                "CoreLibrary", SimpleNamespace(database=self.database, db=self.database)
            )
            self._runtime = _Runtime(
                CoreServices(
                    library=library, cache=self._cache, enable_maintenance=False
                )
            )
            # So does the driver. It would look again after each request, outside of the
            # snapshot; see where the library is opened.
            self._driver._zero_prop_cache()
            self._runtime_version = seen.since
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
            if self._snapshots.strayed:
                return {"refused": "it read outside its snapshot"}
            if self.stale:
                return {"refused": "the library's tables have changed", "stale": True}
            return {"result": to_wire(result)}
        except Exception as error:
            # Without a connection there is nothing more to do here. A new reader may get one.
            self.stale = self.stale or self._snapshots.broken
            return {"refused": type(error).__name__, "stale": self.stale}

    def _read(self, name: str, payload: Any) -> object:
        """
        Run a query's handler inside a snapshot of its own.

        Example:
            >>> reader._read("browse.categories", {})  # doctest: +SKIP


        :param name: One of ``reader_routes``.
        :param payload: The query's payload.
        :return: What the handler returned, or None if the tables have changed.
        """
        self._snapshots.before()
        macros: Any = self.database.macros
        with macros.read_transaction() as connection:
            self._snapshot = connection
            try:
                return self._answer_inside(name, payload, connection)
            finally:
                self._snapshot = None

    def _answer_inside(self, name: str, payload: Any, connection: Any) -> object:
        """
        Run a query's handler with everything it may read from set to one snapshot.

        Example:
            >>> reader._answer_inside("browse.categories", {}, connection)  # doctest: +SKIP


        :param name: One of ``reader_routes``.
        :param payload: The query's payload.
        :param connection: The snapshot's connection, on which nothing has been read yet.
        :return: What the handler returned, or None if the tables have changed.
        """
        from LiuXin_alpha.core.queries import CoreQuery

        seen = self._snapshots.look(connection)
        if seen.tables != self._snapshots.tables:
            self.stale = True
            return None

        def join() -> AbstractContextManager[Any]:
            """Let a handler which wants a snapshot of its own share this one."""
            return nullcontext(connection)

        # The driver asks its main connection what the tables look like. For now that is the
        # snapshot's, so those answers belong to the same version.
        macros: Any = self.database.macros
        self._driver.conn = connection
        macros.read_transaction = join
        self._snapshots.answering(connection)
        try:
            if self._cache is not None:
                self._cache.follow_snapshot()
            runtime = self._runtime_for(seen)
            return self._routes[name](runtime, CoreQuery(name, payload))
        finally:
            self._snapshots.answering(None)
            del macros.read_transaction
            self._driver.conn = self._primary


def open_steadily(
    metadata: Mapping[str, Any], db_type: str, **options: Any
) -> SnapshotReader:
    """
    Open a library, again if its tables were changed just then.

    PostgreSQL's driver refuses tables which change while it reads what they look like. That
    is no reason to do without a reader, and it is over soon.

    Example:
        >>> open_steadily({"database_path": "library.sqlite"}, "SQLite").stale  # doctest: +SKIP
        False


    :param metadata: How to connect to the library.
    :param db_type: Its driver's name.
    :param options: Whatever else ``SnapshotReader`` takes.
    :return: The open reader.
    """
    kind = snapshots_for(db_type)
    for _ in range(OPENINGS - 1):
        before = kind(metadata).tables
        try:
            return SnapshotReader(metadata, db_type, **options)
        except Exception:
            if kind(metadata).tables == before:
                raise
    return SnapshotReader(metadata, db_type, **options)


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
        reader = open_steadily(**options)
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
