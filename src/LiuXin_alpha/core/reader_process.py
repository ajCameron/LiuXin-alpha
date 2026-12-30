"""
Answer questions about a SQLite library in a process of their own.

A Core starts this beside itself, so that whoever browses doesn't wait for whoever edits. See
``dev-docs/core/reads-without-waiting.md``. It can't write, and each answer comes from one
committed version of the library: a request which would read outside its snapshot is refused,
and the Core answers it.

It reads requests from standard input and writes answers to standard output, both as pickles
from and to its own Core. It ends when standard input does, which is also what happens when its
Core dies.

Example:
    >>> sorted(ROUTES)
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
from types import SimpleNamespace
from typing import IO, TYPE_CHECKING, Any

from LiuXin_alpha.core.program_services import browse

if TYPE_CHECKING:
    from LiuXin_alpha.databases.database import Database

# The queries which a reader can answer, each with the function which Core uses too.
ROUTES: Mapping[str, Callable[[Any, Any], Any]] = {
    "browse.categories": browse.browse_categories,
    "browse.category.items": browse.browse_category_items,
    "browse.work": browse.browse_work,
    "browse.works": browse.browse_works,
}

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


class OutsideSnapshotError(RuntimeError):
    """
    Say that a request tried to read another version of the library.

    Example:
        >>> issubclass(OutsideSnapshotError, RuntimeError)
        True
    """


class SnapshotReader:
    """
    Answer requests, each from one version of a library.

    Example:
        >>> reader = SnapshotReader("library.sqlite", "SQLite")  # doctest: +SKIP
        >>> reader.answer("browse.works", {"limit": 50})["result"]["total_count"]  # doctest: +SKIP
        100000
    """

    def __init__(self, path: str, db_type: str) -> None:
        """
        Open a library for reading only.

        Example:
            >>> SnapshotReader("library.sqlite", "SQLite").stale  # doctest: +SKIP
            False


        :param path: The library's file.
        :param db_type: Its driver's name.
        :return: None.
        """
        from LiuXin_alpha.catalog.retrieval.hydration import DatabaseMetadataReadSource
        from LiuXin_alpha.databases.connection_hooks import read_only_connections
        from LiuXin_alpha.databases.database import Database
        from LiuXin_alpha.databases.write_ahead_log import schema_version

        read_only_connections()
        # Taken first: a schema changed while we open is one we may have half read.
        self._schema = schema_version(path)
        self.database: Database = Database(
            metadata={"database_path": path},
            db_type=db_type,
            create=False,
            backup=False,
            enable_storage_manager=False,
            enable_maintenance=False,
            repair_bootstrap_rows=False,
        )
        self.stale = False
        self._answering = False
        self._strayed = False
        source = DatabaseMetadataReadSource(self.database)
        self._runtime = SimpleNamespace(
            database=self.database,
            services=SimpleNamespace(
                database=self.database, read_source=source, cache=None
            ),
        )
        driver: Any = self.database.driver
        self._connect = driver.get_connection
        driver.get_connection = self._guarded
        driver.conn.set_trace_callback(self._used_primary)
        self._driver = driver

    def _guarded(self) -> Any:
        """
        Open the one connection which a request may have.

        Example:
            >>> reader._guarded()  # doctest: +SKIP


        :return: A connection.
        :raises OutsideSnapshotError: If this request has its snapshot already.
        """
        if self._answering:
            self._strayed = True
            raise OutsideSnapshotError("A request read outside its snapshot.")
        return self._connect()

    def _used_primary(self, _statement: str) -> None:
        """
        Notice a request which uses the connection that stays open.

        Example:
            >>> reader._used_primary("SELECT 1")  # doctest: +SKIP


        :param _statement: The SQL, which doesn't matter.
        :return: None.
        """
        self._strayed = self._strayed or self._answering

    def answer(self, name: str, payload: Any) -> dict[str, Any]:
        """
        Answer one request.

        Example:
            >>> reader.answer("browse.works", {"limit": "many"})  # doctest: +SKIP
            {'refused': 'CoreDispatchError'}


        :param name: A route in ``ROUTES``.
        :param payload: The query's payload, already checked by Core.
        :return: The result as Core would send it, or why there is none. Core then answers
            by itself, so every error is its own.
        """
        from LiuXin_alpha.core.queries import CoreQuery
        from LiuXin_alpha.core.wire import to_wire

        self._strayed = False
        try:
            with self.database.macros.read_transaction() as connection:
                version = connection.execute("PRAGMA schema_version").fetchone()
                if version is None or int(version[0]) != self._schema:
                    self.stale = True
                    return {
                        "refused": "the library's tables have changed",
                        "stale": True,
                    }
                # The driver asks its main connection what the tables look like. For now
                # that is the snapshot's, so those answers belong to the same version.
                primary, self._driver.conn = self._driver.conn, connection
                self._answering = True
                try:
                    result = ROUTES[name](self._runtime, CoreQuery(name, payload))
                finally:
                    self._answering = False
                    self._driver.conn = primary
            # Some callers of get_connection carry on without what they couldn't read.
            if self._strayed:
                return {"refused": "it read outside its snapshot"}
            return {"result": to_wire(result)}
        except Exception as error:
            return {"refused": type(error).__name__}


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
        reader = SnapshotReader(**requests.get())
    except Exception as error:
        write_frame(answers, {"failed": f"{type(error).__name__}: {error}"})
        os._exit(1)
    write_frame(answers, {"ready": os.getpid()})
    while not reader.stale:
        name, payload = requests.get()
        write_frame(answers, reader.answer(name, payload))
    os._exit(0)


if __name__ == "__main__":
    main()
