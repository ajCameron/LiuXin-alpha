"""Lifetime catalogue exclusion, including PostgreSQL connection fencing.

A Core owns a catalogue, not a particular SQL transaction. SQLite/APSW use an
OS lock. PostgreSQL takes an exclusive admission lock and downgrades it to a
shared lifetime lock; each issued connection also retains a shared lock. A new
owner must acquire exclusive admission, so it cannot pass an unfinished write
whose owner's control connection has disconnected.
"""

from __future__ import annotations

import json
import os
import threading
import time
import weakref
from contextlib import contextmanager
from contextvars import ContextVar
from functools import wraps
from pathlib import Path

from LiuXin_alpha.core.connections import is_sqlite, resolve_database_connection


class CatalogueOwnedError(RuntimeError):
    """The catalogue already has an owner; attach to that owner's endpoint."""


class CatalogueOwnershipLost(RuntimeError):
    """The owner lost its lifetime lock and may not issue further connections."""


class CatalogueOwnership:
    """Own one authoritative exclusion handle; close only after all work drains."""

    def __init__(
        self,
        *,
        database_path=None,
        db_type="SQLite",
        database_metadata=None,
        database_provider=None,
    ):
        self.connection = resolve_database_connection(
            database_path=database_path,
            db_type=db_type,
            database_metadata=database_metadata,
            database_provider=database_provider,
        )
        self._mutex = threading.RLock()
        self._handle = None
        self._closed = False
        self._pid = os.getpid()
        self._fenced = []
        self._file_identity = None
        self._workers = threading.Condition()
        self._worker_count = 0
        self._closing = False
        self._published_version = None
        self._postgres = not is_sqlite(self.connection["db_type"])
        if self._postgres and self.connection["db_type"] != "PostgreSQL":
            raise ValueError("Core ownership is unsupported for this database backend")
        if self._postgres:
            self._acquire_postgres()
        else:
            self._acquire_file()

    def _acquire_file(self):
        path = Path(self.connection["database_path"])
        if path.exists() and path.stat().st_nlink > 1:
            raise ValueError(
                "Catalogue hard links are ambiguous; use one canonical file"
            )
        self.identity = ("sqlite", os.path.normcase(str(path)))
        self.lock_path = path.with_name(path.name + ".core.lock")
        flags = os.O_RDWR | os.O_CREAT | getattr(os, "O_CLOEXEC", 0)
        fd = os.open(self.lock_path, flags, 0o600)
        handle = os.fdopen(fd, "r+b", buffering=0)
        try:
            if os.name == "nt":
                import msvcrt

                # Lock byte zero, including for an initially empty file.
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            handle.close()
            raise CatalogueOwnedError(
                "Catalogue is already owned by another Core"
            ) from exc
        self._handle = handle
        if path.exists():
            info = path.stat()
            self._file_identity = (info.st_dev, info.st_ino)

    def _acquire_postgres(self):
        from LiuXin_alpha.databases.database_driver_plugins.PostgreSQL.connection import (
            connect_postgres,
        )

        metadata = self.connection["database_metadata"]
        raw = connect_postgres(metadata, prompt_for_password=False)
        try:
            raw.autocommit = True
            with raw.cursor() as cursor:
                cursor.execute(
                    "SELECT current_database(), pg_backend_pid(), hashtext(current_database()), hashtext(%s)",
                    ("liuxin.core.owner:" + metadata["schema"],),
                )
                database, self._backend_pid, key1, key2 = cursor.fetchone()
                self._key = (key1, key2)
                self.identity = (
                    "postgresql",
                    raw.info.host,
                    raw.info.port,
                    database,
                    metadata["schema"],
                )
                cursor.execute("SELECT pg_try_advisory_lock(%s, %s)", self._key)
                if not cursor.fetchone()[0]:
                    raise CatalogueOwnedError(
                        "PostgreSQL catalogue is already owned; configure its endpoint"
                    )
                cursor.execute("SELECT pg_advisory_lock_shared(%s, %s)", self._key)
                cursor.execute("SELECT pg_advisory_unlock(%s, %s)", self._key)
            self._handle = raw
        except BaseException:
            raw.close()
            raise

    def check(self):
        """Never reconnect a lost owner, even if the database is reachable again."""
        with self._mutex:
            if self._closed or self._handle is None or os.getpid() != self._pid:
                raise CatalogueOwnershipLost("Catalogue ownership is no longer valid")
            if self._postgres:
                try:
                    with self._handle.cursor() as cursor:
                        cursor.execute("SELECT 1")
                except Exception as exc:
                    raise CatalogueOwnershipLost(
                        "PostgreSQL ownership connection was lost"
                    ) from exc
            else:
                path = Path(self.connection["database_path"])
                if not path.exists():
                    if self._file_identity is not None:
                        raise CatalogueOwnershipLost("Owned catalogue was removed")
                    return
                info = path.stat()
                if info.st_nlink > 1:
                    raise CatalogueOwnershipLost(
                        "Catalogue acquired an ambiguous hard link"
                    )
                identity = (info.st_dev, info.st_ino)
                if self._file_identity is not None and identity != self._file_identity:
                    raise CatalogueOwnershipLost("Owned catalogue was replaced")
                self._file_identity = identity

    def catalogue_changed(self, runtime):
        """Report whether another connection may have committed since the last call.

        So an owner can skip publishing when a worker only read. The caller holds the
        command lock, which every worker commit also needs. Anything uncertain counts as
        changed, and on PostgreSQL so does a commit to any other database of the server.
        """
        try:
            version = self._version(runtime)
        except Exception:
            self._published_version = None
            return True
        if version == self._published_version:
            return False
        self._published_version = version
        return True

    def _version(self, runtime):
        """Read something which is different after every commit by somebody else.

        SQLite counts those per connection. A snapshot on PostgreSQL has a name, which
        says which transactions it can't see yet.
        """
        if self._postgres:
            with self._mutex, self._handle.cursor() as cursor:
                cursor.execute("SELECT pg_current_snapshot()::text")
                return cursor.fetchone()[0]
        connection = runtime.database.driver.conn
        rows = list(connection.execute("PRAGMA data_version"))
        return (id(connection), int(rows[0][0]))

    def measure(self):
        """Read the size of a PostgreSQL library's rows in bytes, without its indexes.

        This uses the owner's own connection, so it waits for no query or command.
        """
        with self._mutex, self._handle.cursor() as cursor:
            cursor.execute(
                "SELECT coalesce(sum(pg_table_size(c.oid)), 0) FROM pg_class c "
                "JOIN pg_namespace n ON n.oid = c.relnamespace "
                "WHERE n.nspname = %s AND c.relkind = 'r'",
                (self.connection["database_metadata"]["schema"],),
            )
            return int(cursor.fetchone()[0])

    def fence_postgres_connection(self, raw, *, borrowed=False):
        """Admit a fresh raw handle before any catalogue operation.

        Retain the shared lock until the handle closes, including after COMMIT.
        Verify the original owner still holds its lock after acquiring ours. A
        failed admission closes the new handle; it must never escape unfenced.
        This operation requires an unused, idle raw connection.
        """
        with self._mutex:
            self.check()
            if not self._postgres:
                raise TypeError("A PostgreSQL connection requires a PostgreSQL owner")
            if any(reference() is raw for reference in self._fenced):
                return raw
            autocommit = raw.autocommit
            idle = raw.get_transaction_status() == 0
            acquired = False
            try:
                if idle:
                    raw.autocommit = True
                with raw.cursor() as cursor:
                    cursor.execute(
                        "SELECT pg_try_advisory_lock_shared(%s, %s)", self._key
                    )
                    if not cursor.fetchone()[0]:
                        raise CatalogueOwnershipLost(
                            "Another Core is taking catalogue ownership"
                        )
                    acquired = True
                    cursor.execute(
                        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype='advisory' "
                        "AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) "
                        "AND pid=%s AND classid=%s::oid AND objid=%s::oid AND objsubid=2 "
                        "AND mode='ShareLock' AND granted)",
                        (
                            self._backend_pid,
                            self._key[0] & 0xFFFFFFFF,
                            self._key[1] & 0xFFFFFFFF,
                        ),
                    )
                    if not cursor.fetchone()[0]:
                        raise CatalogueOwnershipLost(
                            "Original PostgreSQL owner no longer holds its lock"
                        )
                if idle:
                    raw.autocommit = autocommit
                if len(self._fenced) >= 1024:
                    self._fenced[:] = [
                        ref
                        for ref in self._fenced
                        if ref() is not None and not ref().closed
                    ]
                self._fenced.append(weakref.ref(raw))
            except BaseException:
                if borrowed:
                    if acquired:
                        with raw.cursor() as cursor:
                            cursor.execute(
                                "SELECT pg_advisory_unlock_shared(%s, %s)", self._key
                            )
                    if idle:
                        raw.autocommit = autocommit
                else:
                    raw.close()
                raise
        return raw

    def close(self):
        with self._mutex:
            if self._closed:
                return
            # Borrowed idle handles outlive Core; release only our lock count.
            # Owned handles have already closed during graph teardown.
            for reference in self._fenced:
                raw = reference()
                if raw is not None and not raw.closed:
                    idle = raw.get_transaction_status() == 0
                    previous = raw.autocommit
                    if idle:
                        raw.autocommit = True
                    try:
                        with raw.cursor() as cursor:
                            cursor.execute(
                                "SELECT pg_advisory_unlock_shared(%s, %s)", self._key
                            )
                    finally:
                        if idle:
                            raw.autocommit = previous
            self._fenced.clear()
            self._closed = True
            handle, self._handle = self._handle, None
            if handle is not None:
                # Never unlink lock files: waiters may already hold their inode.
                if not self._postgres and os.name == "nt":
                    import msvcrt

                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                handle.close()

    def __enter__(self):
        self.check()
        return self

    def __exit__(self, *exc):
        self.close()


# How long to leave a write-ahead log which could not be turned on.
LOG_RETRY_SECONDS = 30.0

_current = ContextVar("core_catalogue_owner", default=None)
_constructing = ContextVar("core_owner_constructing", default=False)
_registry_lock = threading.RLock()
_registry = {}


def _connection_key(connection):
    if is_sqlite(connection["db_type"]):
        return (
            "sqlite",
            os.path.normcase(str(Path(connection["database_path"]).resolve())),
        )
    return (
        connection["db_type"],
        json.dumps(connection["database_metadata"], sort_keys=True),
    )


def current_owner():
    return _current.get()


@contextmanager
def owner_scope(owner):
    from LiuXin_alpha.databases.connection_hooks import connection_fence

    token = _current.set(owner)
    try:
        with connection_fence(
            None
            if owner is None
            else lambda connection: owner.fence_postgres_connection(connection)
        ):
            yield
    finally:
        _current.reset(token)


def find_owner(**connection):
    resolved = resolve_database_connection(**connection)
    with _registry_lock:
        return _registry.get(_connection_key(resolved))


def _construction_owner(kwargs):
    from LiuXin_alpha.core.connections import capture_database_connection

    existing = current_owner()
    if existing is not None and _constructing.get():
        return existing, False
    library = kwargs.get("library")
    database = kwargs.get("database")
    if library is not None:
        database = getattr(library, "database", None)
        if database is None:
            database = getattr(library, "db", None)
    if database is not None:
        metadata = getattr(database, "metadata", {})
        if isinstance(metadata, dict) and metadata.get("database_path") == ":memory:":
            return None, False
        connection = capture_database_connection(database)
        if connection is None:
            return None, False  # non-persistent embedded/test facades
    else:
        connection = {
            key: kwargs[key]
            for key in (
                "database_path",
                "db_type",
                "database_metadata",
                "database_provider",
            )
            if key in kwargs
        }
    ledger = kwargs.get("durable_job_path")
    if ledger is not None and is_sqlite(connection.get("db_type", "SQLite")):
        catalogue = Path(connection["database_path"]).expanduser().resolve()
        ledger = Path(ledger).expanduser().resolve()
        if catalogue == ledger or (
            catalogue.exists() and ledger.exists() and catalogue.samefile(ledger)
        ):
            raise ValueError(
                "The job ledger must be separate from the library database"
            )
    if kwargs.get("create") and is_sqlite(connection.get("db_type", "SQLite")):
        Path(connection["database_path"]).expanduser().resolve().parent.mkdir(
            parents=True, exist_ok=True
        )
    with owner_scope(None):
        owner = CatalogueOwnership(**connection)
    owner.runtime = None
    owner.has_log, owner.next_log_attempt = False, None
    owner.readers = None
    owner._original_connections = []
    owner._issued_connections = []
    with _registry_lock:
        key = _connection_key(owner.connection)
        if key in _registry:
            owner.close()
            raise CatalogueOwnedError("Catalogue already has an in-process Core")
        _registry[key] = owner
    if database is not None:
        try:
            _admit_database(owner, database)
        except BaseException:
            release_owner(owner)
            raise
    return owner, True


def _admit_database(owner, database):
    """Keep future driver handles fenced, including on borrowed facades."""
    driver = getattr(database, "driver", None)
    if driver is None:
        return
    previous = getattr(driver, "_core_connection_owner", None)
    if previous is owner:
        return
    if previous is not None:
        raise CatalogueOwnedError("Database driver already belongs to another Core")
    original = driver.get_connection
    raw = getattr(getattr(driver, "conn", None), "raw_connection", None)
    if raw is not None and owner._postgres:
        # Connections opened under owner_scope are already fenced. Reentrant
        # session lock counts are released by connection close, not COMMIT.
        owner.fence_postgres_connection(raw, borrowed=True)

    def attach(connection):
        if connection is not None:

            def before_completion():
                from LiuXin_alpha.core.workflow_context import checkpoint

                owner.check()
                checkpoint()

            connection._liuxin_core_before_completion = before_completion
            connection._liuxin_core_owner = owner
            if isinstance(database.lock, _WorkerBoundary):
                connection._liuxin_core_boundary = database.lock
            if len(owner._issued_connections) >= 1024:
                owner._issued_connections[:] = [
                    ref for ref in owner._issued_connections if ref() is not None
                ]
            owner._issued_connections.append(weakref.ref(connection))
        return connection

    attach(getattr(driver, "conn", None))

    def get_connection():
        owner.check()
        with owner_scope(owner):
            return attach(original())

    try:
        original_ref = weakref.WeakMethod(original)
    except TypeError:
        # Native/provider facades may install a function on each instance.
        # The replacement closure retains it while the driver is alive.
        original_ref = weakref.ref(original)
    driver.get_connection = get_connection
    driver._core_connection_owner = owner
    owner._original_connections.append((weakref.ref(driver), original_ref))


def owned_factory(function):
    @wraps(function)
    def construct(**kwargs):
        owner, acquired = _construction_owner(kwargs)
        try:
            if acquired and owner is not None:
                _settle_log(
                    owner, borrowed=kwargs.get("library") or kwargs.get("database")
                )
            with owner_scope(owner):
                token = _constructing.set(True)
                try:
                    runtime = function(**kwargs)
                finally:
                    _constructing.reset(token)
            runtime._catalogue_owner = owner
            if owner is not None:
                owner.runtime = weakref.ref(runtime)
                if acquired:
                    _provide_readers(owner, runtime)
            return runtime
        except BaseException:
            if acquired and not getattr(owner, "_cleanup_failed", False):
                release_owner(owner)
            raise

    return construct


def owned_runtime(function):
    @wraps(function)
    def construct(self, **kwargs):
        owner, acquired = _construction_owner(kwargs)
        self._catalogue_owner = owner
        try:
            with owner_scope(owner):
                result = function(self, **kwargs)
            if owner is not None:
                owner.runtime = weakref.ref(self)
                _admit_database(owner, self.database)
            return result
        except BaseException:
            if acquired and not getattr(owner, "_cleanup_failed", False):
                release_owner(owner)
            raise

    return construct


def owned_dispatch(function):
    @wraps(function)
    def dispatch(self, *args, **kwargs):
        owner = getattr(self, "_catalogue_owner", None)
        with owner_scope(owner):
            return function(self, *args, **kwargs)

    return dispatch


def _settle_log(owner, *, borrowed):
    """Decide whether this library may have a write-ahead log, before it is opened.

    Only a Core which opens the library itself can also put it back when it closes, so
    one built around somebody else's database leaves the journal alone. So does one with
    a database provider of its own, whose SQLite we don't share.
    """
    if (
        borrowed
        or owner._postgres
        or owner.connection.get("database_provider", "python") != "python"
    ):
        return
    from LiuXin_alpha.databases import write_ahead_log

    path = owner.connection["database_path"]
    owner.has_log = Path(path).is_file() and write_ahead_log.settle(path)
    owner.next_log_attempt = None if owner.has_log else 0.0


def prepare_to_write(runtime):
    """Turn the write-ahead log on before a command; see databases/write_ahead_log.py.

    The caller holds the command lock. If somebody is reading, or it can't be done, the
    usual journal does as well, and it is tried again later. A library which is only
    browsed never gets this far, so its file doesn't change.
    """
    owner = getattr(runtime, "_catalogue_owner", None)
    due = getattr(owner, "next_log_attempt", None)
    if due is None or time.monotonic() < due:
        return
    from LiuXin_alpha.databases import write_ahead_log
    from LiuXin_alpha.utils.logging import default_log

    path = owner.connection["database_path"]
    try:
        connection = runtime.database.driver.get_connection()
        try:
            owner.has_log = write_ahead_log.begin(path, connection)
            owner.next_log_attempt = None
        finally:
            connection.close()
    except Exception as error:
        owner.next_log_attempt = time.monotonic() + LOG_RETRY_SECONDS
        default_log.log_exception(
            "The library keeps its usual journal for now.",
            error,
            "INFO",
            ("path", path),
        )


def _provide_readers(owner, runtime):
    """Remember how to start reader processes for this library, unless its settings say not to.

    Nothing is started before the first question.
    """
    if not _allows_readers(owner):
        return
    from LiuXin_alpha.core.catalogue_reader import CatalogueReaders
    from LiuXin_alpha.core.library_settings import reader_processes

    # The worker for jobs runs already, and shares the connection which this reads with.
    with runtime._command_lock:
        processes = reader_processes(runtime.database.macros)
    if processes:
        patient = processes == "auto"
        owner.readers = CatalogueReaders(
            owner.connection["database_path"],
            owner.connection["db_type"],
            processes=2 if patient else processes,
            cached=runtime.services.cache is not None,
            patient=patient,
            metadata=owner.connection["database_metadata"] if owner._postgres else None,
            size=owner.measure if owner._postgres else None,
        )


def _allows_readers(owner):
    """Tell whether others may read this library without holding up its edits.

    On PostgreSQL they always may. SQLite needs a write-ahead log for it, which the library
    has or will get when it is changed.
    """
    if owner._postgres:
        return owner.connection.get("database_provider", "python") == "python"
    return owner.has_log or owner.next_log_attempt is not None


def notice_waiting(runtime):
    """Start the readers if the caller has to wait for Core's lock, which it takes next.

    So a library which is used by one person at a time, or by one short command, never has
    any. The lock is only tried here: taking and releasing it costs far less than a query.
    """
    readers = getattr(getattr(runtime, "_catalogue_owner", None), "readers", None)
    if readers is None or not readers.asleep or not _allows_readers(runtime._catalogue_owner):
        return
    from LiuXin_alpha.core.catalogue_reader import PATIENCE_SECONDS

    if runtime._command_lock.acquire(timeout=PATIENCE_SECONDS):
        runtime._command_lock.release()
    else:
        readers.wake()


def ask_reader(runtime, name, query, lane):
    """Let a reader process answer, unless only Core can.

    The caller holds no lock, and nothing here may wait for Core's or the database's. A
    query from inside another operation has to see what that operation has done so far,
    and so does one from a thread with an open transaction. A read source of the client's
    own may hold something else than the library.
    """
    from LiuXin_alpha.core.catalogue_reader import UNANSWERED

    owner = getattr(runtime, "_catalogue_owner", None)
    readers = getattr(owner, "readers", None)
    if (
        readers is None
        or not _allows_readers(owner)
        or runtime._lifecycle.depth > 1
        or runtime._command_lock._is_owned()
        or not runtime.services.reads_only_the_library()
        or runtime.database.macros.current_transaction_connection() is not None
    ):
        return UNANSWERED
    runtime._lifecycle.check_admission(name)
    runtime._check_catalogue_ownership(name)
    reader = readers.reader_for(lane, name, query.payload)
    if reader is None:
        return UNANSWERED
    _wait_for_either(runtime, readers, reader)
    return reader.ask(name, query.payload)


def _wait_for_either(runtime, readers, reader):
    """Wait until Core is free or this reader is ready, whichever is first.

    A reader needs a second or two to start, and Core may be busy for much longer. If Core
    is free at once, as it is for whoever is alone, nothing is started.
    """
    from LiuXin_alpha.core.catalogue_reader import PATIENCE_SECONDS

    while not reader.ready:
        if runtime._command_lock.acquire(timeout=PATIENCE_SECONDS):
            runtime._command_lock.release()
            return
        readers.wake()
        reader.wake()


def readers_status(runtime):
    """Describe the reader processes, or None for a library without any."""
    readers = getattr(getattr(runtime, "_catalogue_owner", None), "readers", None)
    return None if readers is None else readers.status()


def close_readers(owner):
    """End the reader processes, so that nothing but Core has the library open."""
    readers = getattr(owner, "readers", None)
    if readers is not None:
        readers.close()


def release_owner(owner):
    if owner is None:
        return
    close_readers(owner)
    if getattr(owner, "has_log", False):
        from LiuXin_alpha.databases import write_ahead_log

        owner.has_log = False
        # Everything of ours is closed by now, and nobody else may own the file yet.
        write_ahead_log.end(owner.connection["database_path"])
    for driver_ref, original_ref in getattr(owner, "_original_connections", ()):
        driver, original = driver_ref(), original_ref()
        if driver is not None and original is not None:
            driver.get_connection = original
            driver._core_connection_owner = None
    for reference in getattr(owner, "_issued_connections", ()):
        connection = reference()
        if (
            connection is not None
            and getattr(connection, "_liuxin_core_owner", None) is owner
        ):
            del connection._liuxin_core_before_completion
            del connection._liuxin_core_owner
            if "_liuxin_core_boundary" in vars(connection):
                del connection._liuxin_core_boundary
    owner._issued_connections = []
    owner._original_connections = []
    owner.close()
    with _registry_lock:
        key = _connection_key(owner.connection)
        if _registry.get(key) is owner:
            del _registry[key]


class _WorkerBoundary:
    """Order each private worker database unit behind the Core commit boundary."""

    def __init__(self, owner, lock):
        self.owner, self.lock = owner, lock
        self.local = threading.local()

    def acquire(self, blocking=True, timeout=-1):
        from LiuXin_alpha.core.workflow_context import checkpoint

        runtime = self.owner.runtime()
        if runtime is None:
            raise CatalogueOwnershipLost("Owning Core no longer exists")
        outer = runtime._command_lock
        if not outer.acquire(blocking, timeout):
            return False
        try:
            self.owner.check()
            checkpoint()
            if not self.lock.acquire(blocking, timeout):
                outer.release()
                return False
            self.local.depth = getattr(self.local, "depth", 0) + 1
            return True
        except BaseException:
            outer.release()
            raise

    def release(self):
        runtime = self.owner.runtime()
        self.lock.release()
        self.local.depth -= 1
        try:
            if self.local.depth == 0 and self.owner.catalogue_changed(runtime):
                from LiuXin_alpha.core.workflow_context import without_cancellation

                with without_cancellation():
                    runtime.services.reconcile({"source": "owned_worker"})
                    graph = runtime._library_services
                    if graph is not None and graph.storage is not None:
                        report = graph.storage.synchronize_configurations()
                        if report.failed_configurations:
                            from LiuXin_alpha.core.services import (
                                CoreServiceReconciliationError,
                            )

                            raise CoreServiceReconciliationError(
                                "Committed worker changes require Store reconciliation.",
                                receipt={
                                    "source": "owned_worker",
                                    "storage_issues": len(report.issues),
                                },
                            )
        except BaseException:
            # Publish again next time, whether or not anything else has committed.
            self.owner._published_version = None
            raise
        finally:
            runtime._command_lock.release()

    def __enter__(self):
        self.acquire()
        return self

    def __exit__(self, *exc):
        self.release()


@contextmanager
def owned_worker_library(owner, **options):
    with owner._workers:
        if owner._closing:
            raise CatalogueOwnershipLost("Core is draining its catalogue workers")
        owner._worker_count += 1
    try:
        with _owned_worker_library(owner, **options) as services:
            yield services
    finally:
        with owner._workers:
            owner._worker_count -= 1
            owner._workers.notify_all()


def drain_workers(owner):
    if owner is None:
        return
    with owner._workers:
        owner._closing = True
        while owner._worker_count:
            owner._workers.wait()


def _require_stores_read(database):
    """
    Refuse a job's library whose list of Stores could not be read at all.

    One Store which won't open is no reason to stop a job that may not need it. But with
    none known, the job would fail later with only the missing Store's UUID to go by.

    Example:
        >>> _require_stores_read(services.database)  # doctest: +SKIP


    :param database: The job's catalogue, with its Store report.
    :raises StorageManagementError: With the reason, if the list was not read.
    """
    from LiuXin_alpha.storage.api import StorageManagementError

    report = getattr(database, "storage_bootstrap_report", None)
    for issue in getattr(report, "issues", ()):
        if issue.store_ref is None and issue.store_name is None:
            raise StorageManagementError(
                f"This job couldn't read the library's Stores: {issue.reason}"
            )


def _prepared_storage(runtime):
    """
    Give the report of the storage manager which prepared Core's catalogue, if one did.

    Nothing but Core and its workers can write to the catalogue while Core owns it, and
    they write only current records. So a worker need not look for old ones, which reads
    every record while Core's other clients wait.

    Example:
        >>> _prepared_storage(runtime).envelope_rows_upgraded  # doctest: +SKIP
        0


    :param runtime: The Core which owns the catalogue.
    :return: Its report, or None when the worker must prepare the catalogue itself.
    """
    database = runtime.library.db
    storage = getattr(database, "storage", None)
    if (
        getattr(storage, "metadata_is_durable", False) is not True
        or storage.db is not database
    ):
        return None
    return storage.storage_migration_report


@contextmanager
def _owned_worker_library(owner, **options):
    """Issue an owner-controlled private graph; never transfer the primary handle.

    Filesystem/network work stays outside the command lock. Database operations
    use the shared commit boundary and reconcile the owner's cache before another
    client can enter. The graph is closed before the worker releases its scope.
    """
    from LiuXin_alpha.core.library_services import LibraryServices

    runtime = owner.runtime() if owner.runtime is not None else None
    if runtime is None:
        raise CatalogueOwnershipLost("Owning Core is unavailable")
    with owner_scope(owner):
        # Starting Stores can wait on slow services. Leave it until this graph has
        # its commit boundary and no longer holds up the owner's other clients.
        defer = options.get("enable_storage_manager", True)
        with runtime._command_lock:
            owner.check()
            services = LibraryServices.open(
                **options,
                defer_storage_bootstrap=defer,
                storage_prepared=_prepared_storage(runtime),
            )
            try:
                _admit_database(owner, services.database)
                # The facade contract lets a provider leave its lock unset.
                boundary = _WorkerBoundary(
                    owner, services.database.lock or threading.RLock()
                )
                services.database.lock = boundary
                # Some providers expose the wrapper lock through a read-only
                # property backed by the driver. Keep all public lock aliases
                # on the owner boundary before issuing this private graph.
                services.database.driver.lock = boundary
                if services.database.driver_wrapper.lock is not boundary:
                    services.database.driver_wrapper.lock = boundary
                primary = getattr(services.database.driver, "conn", None)
                if primary is not None:
                    primary._liuxin_core_boundary = boundary
            except BaseException:
                services.close()
                raise
        with services:
            if defer:
                services.bootstrap_storage(
                    startup=options.get("storage_startup_on_add", False),
                    strict=options.get("strict_storage_manager_bootstrap", False),
                )
                _require_stores_read(services.database)
            from LiuXin_alpha.core.workflow_context import expected_library_uuid

            expected = expected_library_uuid()
            if expected is not None and str(services.database.uuid) != expected:
                raise ValueError("Workflow target catalogue identity changed")
            yield services
