"""Own the complete resource graph for one open LiuXin library.

``LibraryServices`` is the single composition root for database-backed library
work.  It opens resources in dependency order and closes every resource it owns
in reverse order.  A failed open performs the same compensating teardown before
the original error is allowed to escape, restoring displaced cache bindings on
borrowed storage. Runtime installation failure uses the same rollback policy.
"""

from __future__ import annotations

import pathlib
from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager, ExitStack, closing
from contextvars import ContextVar, Token
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Self

from LiuXin_alpha.configuration import capture_preferences, use_preferences
from LiuXin_alpha.core.connections import resolve_database_connection
from LiuXin_alpha.databases.hidden_passwords import without_passwords

if TYPE_CHECKING:
    from types import TracebackType

    from LiuXin_alpha.caches.api import CacheAPI, StorageCacheAPI
    from LiuXin_alpha.caches.field_metadata import FieldMetadata
    from LiuXin_alpha.catalog.api.retrieval.hydration import MetadataReadSourceAPI
    from LiuXin_alpha.catalog.catalog import Catalog
    from LiuXin_alpha.core.services import CoreServices
    from LiuXin_alpha.databases.api.database_api import DatabaseAPI
    from LiuXin_alpha.databases.api.maintenance_api import DatabaseMaintainerAPI
    from LiuXin_alpha.databases.dbprefs import DBPrefs
    from LiuXin_alpha.library import Library
    from LiuXin_alpha.storage.durable_manager import StorageManager
    from LiuXin_alpha.storage.utils.migrations import StorageMigrationReport


@dataclass
class _LibraryPreferenceScope:
    """Restore both the preference binding and this graph's context bookkeeping."""

    context: AbstractContextManager[None]
    token: Token[tuple[_LibraryPreferenceScope, ...]] | None = None


class LibraryServicesCloseError(RuntimeError):
    """Report one or more cleanup failures after every closer was attempted."""

    def __init__(self, failures: tuple[tuple[str, BaseException], ...]) -> None:
        self.failures = failures
        summary = "; ".join(
            f"{name}: {type(error).__name__}: {error}" for name, error in failures
        )
        super().__init__(f"Library service cleanup failed ({summary})")


def _capture_close(
    failures: list[tuple[str, BaseException]],
    name: str,
    closer: Callable[[], object],
) -> None:
    """Run one closer and retain its failure so later closers still run."""

    try:
        closer()
    except BaseException as error:
        failures.append((name, error))


def _stop_maintenance(maintenance: DatabaseMaintainerAPI | None) -> None:
    """Stop an owned maintenance facade and briefly join its engine when present."""

    stop = getattr(maintenance, "stop", None)
    if callable(stop):
        stop()
    engine = getattr(maintenance, "maintainer", None)
    join = getattr(engine, "join", None)
    if callable(join):
        join(timeout=1)


def _close_owned_storage(database: DatabaseAPI, storage: StorageManager) -> None:
    """Close an owned manager and remove its temporary database back-reference."""

    try:
        storage.close()
    finally:
        if getattr(database, "storage", None) is storage:
            database.storage = None
            database.storage_bootstrap_report = None


def _close_owned_maintenance(
    database: DatabaseAPI, maintenance: DatabaseMaintainerAPI | None
) -> None:
    """Stop owned maintenance and restore the database's disabled callback state."""

    try:
        _stop_maintenance(maintenance)
    finally:
        initialise = getattr(database, "configure_maintenance", None)
        if (
            callable(initialise)
            and getattr(database, "maintenance", None) is maintenance
        ):
            initialise(enabled=False)


def _stop_reusing_numbers(database: DatabaseAPI) -> None:
    """
    Bring a library made before 2026-12-29 up to date, so no row number is given out twice.

    A library which can't be changed now, because it is read-only or in use, still opens. The
    next opening tries again.

    Example:
        >>> _stop_reusing_numbers(database)  # doctest: +SKIP


    :param database: The catalogue just opened. PostgreSQL's needs nothing.
    :return: None.
    """
    from LiuXin_alpha.databases.row_numbers import (
        stop_reusing_numbers,
        tables_reusing_numbers,
    )
    from LiuXin_alpha.utils.logging import default_log

    if hasattr(database.driver, "schema"):
        return
    try:
        with closing(database.driver.get_connection()) as connection:
            needed = tables_reusing_numbers(connection)
        if needed:
            with database.macros.transaction(serialized=True) as connection:
                stop_reusing_numbers(connection)
            default_log.info(
                f"{len(needed)} tables no longer reuse a deleted row's number."
            )
    except Exception as error:
        default_log.log_exception(
            "This library can still give a deleted row's number to a new row.",
            error,
            "WARNING",
        )


class LibraryServices:
    """Own one Library and the database, storage, cache and Catalog behind it."""

    def __init__(
        self,
        *,
        library: Library,
        core_services: CoreServices,
        database: DatabaseAPI,
        storage: StorageManager | None,
        maintenance: DatabaseMaintainerAPI | None,
        exit_stack: ExitStack,
        close_failures: list[tuple[str, BaseException]],
    ) -> None:
        self.library = library
        self.core_services = core_services
        self.preferences = core_services.preferences
        self.database = database
        self.storage = storage
        self.maintenance = maintenance
        self._exit_stack = exit_stack
        self._close_failures = close_failures
        self._closed = False
        self._preference_scopes: ContextVar[tuple[_LibraryPreferenceScope, ...]] = (
            ContextVar("liuxin_library_preference_scopes", default=())
        )

    @staticmethod
    def replace_database(
        *,
        database_path: str | pathlib.Path,
        backup_path: str | pathlib.Path,
        db_type: str = "SQLite",
    ) -> pathlib.Path:
        """Replace an offline file database with an explicit recovery destination.

        No library graph may be using the target. Opening the replacement is a
        separate operation; a failed later bootstrap does not remove its backup.
        """
        from LiuXin_alpha.core.ownership import CatalogueOwnership
        from LiuXin_alpha.databases.database import Database

        with CatalogueOwnership(database_path=database_path, db_type=db_type):
            return Database.replace_database(
                {"database_path": str(pathlib.Path(database_path).expanduser())},
                backup_path=backup_path,
                db_type=db_type,
            )

    @staticmethod
    def recover_sqlite_database(
        database_path: str | pathlib.Path, *, run_integrity_check: bool
    ) -> dict[str, object]:
        """Checkpoint a local SQLite database and optionally inspect its integrity.

        Own and close the recovery connection, including the comparison functions
        needed by expression indexes. Report checkpoint counters and the first
        integrity result without promising exclusive access or automatic repair.
        This writable operation can create a missing file, matching the local
        unlock command's existing behavior. Callers own process/sidecar handling.
        """
        import sqlite3

        from LiuXin_alpha.databases.search_functions import register_search_functions

        conn = sqlite3.connect(str(database_path), timeout=5.0, isolation_level=None)
        try:
            register_search_functions(conn)
            conn.execute("PRAGMA busy_timeout = 5000;")
            checkpoint = conn.execute("PRAGMA wal_checkpoint(TRUNCATE);").fetchone()
            busy = int(checkpoint[0]) if checkpoint and len(checkpoint) > 0 else -1
            log_frames = (
                int(checkpoint[1]) if checkpoint and len(checkpoint) > 1 else -1
            )
            ckpt_frames = (
                int(checkpoint[2]) if checkpoint and len(checkpoint) > 2 else -1
            )
            integrity = None
            if run_integrity_check:
                row = conn.execute("PRAGMA integrity_check;").fetchone()
                integrity = "" if not row else str(row[0])
            return {
                "checkpoint_busy": busy,
                "checkpoint_log_frames": log_frames,
                "checkpoint_frames_checkpointed": ckpt_frames,
                "integrity_check": integrity,
            }
        finally:
            conn.close()

    @staticmethod
    def _bootstrap_storage(
        database: Any, storage: Any, *, startup: bool, strict: bool
    ) -> None:
        """Load and optionally start every configured Store, then record the report."""
        from LiuXin_alpha.storage.api import StorageManagementError
        from LiuXin_alpha.storage.durable_manager import (
            StorageBootstrapIssue,
            StorageBootstrapReport,
        )
        from LiuXin_alpha.utils.logging import default_log

        try:
            report = storage.load_from_database(
                database,
                include_offline=False,
                clear_existing=True,
                startup=startup,
            )
        except Exception as error:
            if strict:
                raise
            default_log.log_exception(
                "Storage manager bootstrap failed.",
                error,
                "WARNING",
                (
                    "database_path",
                    (
                        without_passwords(metadata.get("database_path"))
                        if (metadata := getattr(database, "metadata", None))
                        else None
                    ),
                ),
            )
            report = StorageBootstrapReport(
                discovered_configurations=1,
                loaded_stores=0,
                skipped_configurations=0,
                failed_configurations=1,
                issues=(
                    StorageBootstrapIssue(
                        None,
                        None,
                        str(error) or type(error).__name__,
                    ),
                ),
            )
        database.storage_bootstrap_report = report
        if strict and not report.ok:
            details = "; ".join(
                f"{issue.store_name or issue.store_ref or 'unknown Store'}: "
                f"{issue.reason}"
                for issue in report.issues
            )
            suffix = f" ({details})" if details else ""
            raise StorageManagementError(
                "Storage manager bootstrap failed for "
                f"{report.failed_configurations} of "
                f"{report.discovered_configurations} configured Stores{suffix}."
            )

    def bootstrap_storage(self, *, startup: bool, strict: bool) -> None:
        """
        Finish a graph opened with ``defer_storage_bootstrap=True``.

        Starting Stores can wait on slow or unreachable services, so an owner defers
        it until the graph no longer holds the shared command lock.
        """
        if self.storage is not None:
            self._bootstrap_storage(
                self.database, self.storage, startup=startup, strict=strict
            )

    @classmethod
    def open(
        cls,
        *,
        database: DatabaseAPI | None = None,
        database_path: str | pathlib.Path | None = None,
        db_type: str = "SQLite",
        database_metadata: Mapping[str, Any] | None = None,
        database_provider: str | None = None,
        create: bool = False,
        backup: bool = False,
        enable_storage_manager: bool = True,
        strict_storage_manager_bootstrap: bool = False,
        storage_startup_on_add: bool = False,
        defer_storage_bootstrap: bool = False,
        storage_prepared: StorageMigrationReport | None = None,
        repair_bootstrap_rows: bool = True,
        enable_maintenance: bool = True,
        catalog: Catalog | None = None,
        cache: CacheAPI | StorageCacheAPI | None = None,
        cache_type: str | None = None,
        cache_kwargs: Mapping[str, Any] | None = None,
        read_source: MetadataReadSourceAPI | None = None,
        cache_allow_database_fallback: bool = True,
        preferences: Any | None = None,
        library_preferences: DBPrefs | None = None,
        field_metadata: FieldMetadata | None = None,
        maintenance: DatabaseMaintainerAPI | None = None,
    ) -> Self:
        """Open one library graph and unwind its resources on failure.

        ``create=False`` requires an existing catalogue. ``create=True`` requires
        an absent file or empty server schema. Replacement
        is a separate offline operation with a mandatory recovery backup.
        ``defer_storage_bootstrap=True`` attaches an empty storage manager; the caller
        must then use :meth:`bootstrap_storage` before relying on any Store.
        ``storage_prepared`` is the report of a storage manager which has prepared
        this catalogue and still holds it, so that this one need not do so again.

        Capture a concrete application store and resolve connection metadata before
        opening resources. Construction and rollback bind that store. The returned
        graph is already open; entering its context also binds the store for the
        caller's work and restores the previous selection after cleanup.
        """

        if database is None and database_path is None and not database_metadata:
            raise ValueError("Provide either `database` or `database_path`.")
        if database is not None and (
            database_path is not None or database_metadata is not None
        ):
            raise ValueError("Provide only one of `database` or `database_path`.")

        preferences = capture_preferences(
            preferences
            if preferences is not None
            else getattr(database, "preferences", None)
        )
        with use_preferences(preferences):
            stack = ExitStack()
            failures: list[tuple[str, BaseException]] = []
            core_services = None

            def own(name: str, closer: Callable[[], object]) -> None:
                stack.callback(_capture_close, failures, name, closer)

            try:
                if database is None:
                    from LiuXin_alpha.databases.providers import open_database

                    connection = resolve_database_connection(
                        database_path=database_path,
                        db_type=db_type,
                        database_metadata=database_metadata,
                        database_provider=database_provider,
                    )
                    metadata = connection["database_metadata"]
                    db_type = connection["db_type"]
                    if create and db_type.casefold() not in {
                        "postgres",
                        "postgresql",
                        "pg",
                    }:
                        pathlib.Path(connection["database_path"]).parent.mkdir(
                            parents=True, exist_ok=True
                        )
                    database = open_database(
                        database_provider=database_provider or "python",
                        metadata=metadata,
                        db_type=db_type,
                        create=create,
                        backup=backup,
                        enable_storage_manager=False,
                        enable_maintenance=False,
                        repair_bootstrap_rows=repair_bootstrap_rows,
                        application_preferences=preferences,
                    )
                    own("database", database.close)

                    if storage_prepared is None:
                        _stop_reusing_numbers(database)

                storage = getattr(database, "storage", None)
                if enable_storage_manager and storage is None:
                    from LiuXin_alpha.storage.api import StorageManagementError
                    from LiuXin_alpha.storage.durable_manager import (
                        StorageBootstrapIssue,
                        StorageBootstrapReport,
                        StorageManager,
                    )
                    from LiuXin_alpha.utils.logging import default_log

                    storage = StorageManager(
                        db=database,
                        prepared=storage_prepared,
                        startup_on_add=storage_startup_on_add,
                    )
                    database.storage = storage
                    own(
                        "storage",
                        lambda: _close_owned_storage(database, storage),
                    )
                    if not defer_storage_bootstrap:
                        cls._bootstrap_storage(
                            database,
                            storage,
                            startup=storage_startup_on_add,
                            strict=strict_storage_manager_bootstrap,
                        )

                active_maintenance = maintenance
                if active_maintenance is None:
                    active_maintenance = getattr(database, "maintenance", None)
                if enable_maintenance and active_maintenance is None:
                    initialise = getattr(database, "configure_maintenance", None)
                    if not callable(initialise):
                        raise TypeError(
                            "The database cannot attach an owned maintenance service."
                        )
                    initialise(enabled=True)
                    active_maintenance = database.maintenance
                    own(
                        "maintenance",
                        lambda: _close_owned_maintenance(
                            database,
                            active_maintenance,
                        ),
                    )

                from LiuXin_alpha.library import Library

                library = Library(
                    database=database,
                    storage=storage,
                )

                from LiuXin_alpha.core.services import CoreServices

                core_services = CoreServices(
                    library=library,
                    database_provider=database_provider,
                    catalog=catalog,
                    cache=cache,
                    cache_type=cache_type,
                    cache_kwargs=cache_kwargs,
                    read_source=read_source,
                    preferences=preferences,
                    library_preferences=library_preferences,
                    field_metadata=field_metadata,
                    maintenance=active_maintenance,
                    enable_maintenance=enable_maintenance,
                    cache_allow_database_fallback=cache_allow_database_fallback,
                    close_cache_on_shutdown=None,
                    close_library_on_shutdown=False,
                )
                own("core services", core_services.close)

                # Catalog construction is part of opening the graph, not a later
                # request-dependent side effect.  It currently owns no close handle.
                _ = core_services.catalog

                return cls(
                    library=library,
                    core_services=core_services,
                    database=database,
                    storage=storage,
                    maintenance=active_maintenance,
                    exit_stack=stack.pop_all(),
                    close_failures=failures,
                )
            except BaseException as startup_error:
                if core_services is not None:
                    _capture_close(
                        failures,
                        "core services rollback",
                        core_services._abort_startup,
                    )
                stack.close()
                if failures:
                    cleanup_error = LibraryServicesCloseError(tuple(failures))
                    raise BaseExceptionGroup(
                        "Library service startup and rollback failed",
                        [startup_error, cleanup_error],
                    ) from None
                raise

    @property
    def closed(self) -> bool:
        """Return whether teardown has already been attempted."""

        return self._closed

    def close(self) -> None:
        """Close every owned resource once, even when an earlier close fails."""

        if self._closed:
            return
        self._closed = True
        with use_preferences(self.preferences):
            self._exit_stack.close()
        if self._close_failures:
            raise LibraryServicesCloseError(tuple(self._close_failures))

    def _abort_startup(self) -> None:
        """Restore borrowed bindings when the enclosing runtime cannot open."""
        if self._closed:
            return
        _capture_close(
            self._close_failures,
            "core services rollback",
            self.core_services._abort_startup,
        )
        self.close()

    def __enter__(self) -> Self:
        """Bind this graph's application store until the matching context exit."""
        if self._closed:
            raise RuntimeError("Library services are closed")
        scope = _LibraryPreferenceScope(use_preferences(self.preferences))
        scope.context.__enter__()
        scope.token = self._preference_scopes.set(
            (*self._preference_scopes.get(), scope)
        )
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        """Close the complete owned graph when its context exits."""

        scopes = self._preference_scopes.get()
        if not scopes:
            raise RuntimeError("Library services context was not entered here")
        scope = scopes[-1]
        assert scope.token is not None
        # Reset removes this graph's ContextVar from the caller context. Merely
        # storing an empty tuple would retain a new key for every closed graph.
        self._preference_scopes.reset(scope.token)
        try:
            self.close()
        finally:
            scope.context.__exit__(exc_type, exc, traceback)


__all__ = ["LibraryServices", "LibraryServicesCloseError"]
