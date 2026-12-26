"""
Compose a direct Core runtime through its library owner or select an HTTP client.

Runtime construction can open/create a database and bootstrap services; remote
client selection only configures a client and does not start or probe a server.
"""

from __future__ import annotations

import pathlib
from collections.abc import Iterable, Mapping
from contextlib import AbstractContextManager
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.preferences.schema import PreferenceDeclaration

    from LiuXin_alpha.caches.api import CacheAPI, StorageCacheAPI
    from LiuXin_alpha.caches.field_metadata import FieldMetadata
    from LiuXin_alpha.catalog.api.retrieval.hydration import MetadataReadSourceAPI
    from LiuXin_alpha.catalog.catalog import Catalog
    from LiuXin_alpha.databases.api.database_api import DatabaseAPI
    from LiuXin_alpha.databases.api.maintenance_api import DatabaseMaintainerAPI
    from LiuXin_alpha.databases.dbprefs import DBPrefs
    from LiuXin_alpha.library import Library
    from LiuXin_alpha.plugins.management.service import PluginManager
    from LiuXin_alpha.utils.jobs.manager import JobManagerAPI


from LiuXin_alpha_plugins.providers.api import ProviderAPI

from LiuXin_alpha.configuration import (
    ConfigurationPaths,
    capture_preferences,
    use_preferences,
)
from LiuXin_alpha.core.api import CoreClientAPI
from LiuXin_alpha.core.connections import is_sqlite, resolve_database_connection
from LiuXin_alpha.core.ownership import owned_factory
from LiuXin_alpha.core.proxies.local import LocalCoreClient
from LiuXin_alpha.core.proxies.remote import RemoteCoreClient
from LiuXin_alpha.core.runtime import CoreRuntime


@owned_factory
def create_core(
    *,
    library: Library | None = None,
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
    enable_maintenance: bool = True,
    repair_bootstrap_rows: bool = True,
    catalog: Catalog | None = None,
    cache: CacheAPI | StorageCacheAPI | None = None,
    cache_type: str | None = None,
    cache_kwargs: Mapping[str, Any] | None = None,
    read_source: MetadataReadSourceAPI | None = None,
    cache_allow_database_fallback: bool = True,
    core_uuid: str | None = None,
    core_version: str = "2.0.0",
    api_version: str = "2.0",
    job_manager: JobManagerAPI | None = None,
    durable_job_path: str | pathlib.Path | None = None,
    start_jobs: bool = True,
    close_job_manager_on_shutdown: bool | None = None,
    preferences: Any | None = None,
    configuration_paths: ConfigurationPaths | None = None,
    library_preferences: DBPrefs | None = None,
    field_metadata: FieldMetadata | None = None,
    maintenance: DatabaseMaintainerAPI | None = None,
    providers: Iterable[ProviderAPI] = (),
    provider_sources_directory: str | None = None,
    plugin_manager: PluginManager | None = None,
    plugin_preference_declarations: Iterable[PreferenceDeclaration] = (),
) -> CoreRuntime:
    """
    Build a Core runtime around a borrowed library or an owned LibraryServices graph.

    A supplied library excludes database/database-path arguments and remains
    caller-owned at shutdown. Otherwise ``LibraryServices`` opens the database,
    storage, cache and Catalog graph and closes every owned resource in reverse
    order. A supplied database remains borrowed, while resources constructed
    around it remain owned by this Core session.

    Cache ownership follows CoreServices: a cache created by type is owned, while
    an injected cache is borrowed. The default job manager is process-global and
    is not shut down unless explicitly requested. Runtime-construction failure
    closes the already-open LibraryServices graph before propagating.

    Example:
        >>> runtime = create_core(database_path="library.sqlite", create=False)  # doctest: +SKIP
        >>> runtime.shutdown()  # doctest: +SKIP


    :param library: Optional existing library facade to borrow instead of constructing one.
    :param database: Existing database object wrapped when no library is supplied.
    :param database_path: Database file path or server connection/service selector used when opening a database.
    :param db_type: Driver selector for a database opened by the library.
    :param database_metadata: Backend connection options retained for workers; PostgreSQL metadata may supply the target when database_path is omitted.
    :param database_provider: Whole-database factory selector, independent of db_type.
    :param create: Request new database creation; existing files or populated server schemas are rejected.
    :param backup: Compatibility argument; ordinary opening never implicitly replaces a database.
    :param enable_storage_manager: Storage-manager setup flag for a newly opened database.
    :param strict_storage_manager_bootstrap: Whether new-database storage bootstrap should use strict failure handling.
    :param storage_startup_on_add: Whether newly bootstrapped stores should start as they are added.
    :param enable_maintenance: Maintenance-service setup flag for a newly opened database.
    :param repair_bootstrap_rows: Whether new-database bootstrap may repair its required rows.
    :param catalog: Optional Catalog service injected into CoreServices instead of lazy composition.
    :param cache: Optional borrowed cache; mutually exclusive with ``cache_type`` in CoreServices.
    :param cache_type: Optional cache implementation selector for an owned cache.
    :param cache_kwargs: Keyword options for cache construction when a cache type is supplied.
    :param read_source: Optional explicit metadata read source instead of deriving one from database/cache.
    :param cache_allow_database_fallback: Whether the composed cache-backed read source may use database fallback.
    :param core_uuid: Advertised identity override; the runtime generates a UUID for a falsey value.
    :param core_version: Advertised runtime implementation version, converted to text without version validation.
    :param api_version: Advertised command/query contract version, converted to text.
    :param job_manager: Optional job manager; omission uses the shared process-default manager.
    :param start_jobs: Start durable queue recovery and delivery; false opens an explicit inspection session.
    :param durable_job_path: Optional local ledger path; owned SQLite/APSW libraries default to a .jobs.sqlite sidecar, while server databases need an explicit ledger.
    :param close_job_manager_on_shutdown: Explicit manager-close policy; ``None`` currently defaults to false.
    :param preferences: Optional application store captured before construction; a live proxy resolves to its current concrete store. Borrowed database preferences are the next fallback.
    :param configuration_paths: Fixed application/component paths; exclusive with an injected store. Settings are loaded before opening database/storage resources.
    :param library_preferences: Optional per-library preference service injected into CoreServices.
    :param field_metadata: Optional field-description service injected into CoreServices.
    :param maintenance: Optional maintenance facade injected independently of database-construction flags.
    :param providers: Borrowed source instances configured by the application/plugin owner; never automatically discovered or closed.
    :param provider_sources_directory: Optional trusted directory containing managed Provider configuration revisions and snapshots.
    :param plugin_manager: Optional plugin administration service with captured component scope.
    :param plugin_preference_declarations: Passive host-approved settings schemas for non-Provider contributions; Providers use installed descriptors.
    :return: Initialized in-process runtime with named handlers registered and no HTTP server started.
    :raises ValueError: For conflicting/missing construction inputs or incompatible cache-selection arguments.
    """

    if configuration_paths is not None:
        if preferences is not None:
            raise ValueError("Provide preferences or configuration_paths, not both.")
        from LiuXin_alpha.preferences import Preferences

        preferences = Preferences(paths=configuration_paths, upgrade_on_load=False)
    supplied_library = library is not None
    if supplied_library and (
        database is not None
        or database_path is not None
        or database_metadata is not None
    ):
        raise ValueError("Provide `library`, or a database/database_path, not both.")
    if durable_job_path is not None and (library is not None or database is not None):
        raise ValueError("durable_job_path requires an owned database connection")
    selected_database = database
    if library is not None:
        selected_database = getattr(library, "database", None)
        if selected_database is None:
            selected_database = getattr(library, "db", None)
    preferences = capture_preferences(
        preferences
        if preferences is not None
        else getattr(selected_database, "preferences", None)
    )
    if library is None and database is None:
        connection = resolve_database_connection(
            database_path=database_path,
            db_type=db_type,
            database_metadata=database_metadata,
            database_provider=database_provider,
        )
        database_path = connection["database_path"]
        db_type = connection["db_type"]
        database_metadata = connection["database_metadata"]
    library_services = None
    if library is None:
        from LiuXin_alpha.core.library_services import LibraryServices

        with use_preferences(preferences):
            library_services = LibraryServices.open(
                database=database,
                database_path=database_path,
                db_type=db_type,
                database_metadata=database_metadata,
                database_provider=database_provider,
                create=create,
                backup=backup,
                enable_storage_manager=enable_storage_manager,
                strict_storage_manager_bootstrap=strict_storage_manager_bootstrap,
                storage_startup_on_add=storage_startup_on_add,
                enable_maintenance=enable_maintenance,
                repair_bootstrap_rows=repair_bootstrap_rows,
                catalog=catalog,
                cache=cache,
                cache_type=cache_type,
                cache_kwargs=cache_kwargs,
                read_source=read_source,
                cache_allow_database_fallback=cache_allow_database_fallback,
                preferences=preferences,
                library_preferences=library_preferences,
                field_metadata=field_metadata,
                maintenance=maintenance,
            )
        library = library_services.library
    durable_jobs = None
    try:
        if database_path is not None:
            if durable_job_path is None and is_sqlite(db_type):
                source_path = pathlib.Path(database_path).expanduser().resolve()
                durable_job_path = source_path.with_name(
                    source_path.name + ".jobs.sqlite"
                )
            if durable_job_path is not None:
                from LiuXin_alpha.core.durable_jobs import DurableJobService
                from LiuXin_alpha.core.library_services import LibraryServices

                worker_path = database_path
                ledger_path = pathlib.Path(durable_job_path).expanduser().resolve()
                if is_sqlite(db_type):
                    worker_path = pathlib.Path(database_path).expanduser().resolve()
                    if ledger_path == worker_path or (
                        ledger_path.exists()
                        and worker_path.exists()
                        and ledger_path.samefile(worker_path)
                    ):
                        raise ValueError(
                            "The job ledger must be separate from the library database"
                        )
                assert library_services is not None
                worker_connection = library_services.core_services.database_connection
                assert worker_connection is not None

                def open_worker_library(
                    *, storage: bool = enable_storage_manager
                ) -> AbstractContextManager[LibraryServices]:
                    # Each worker owns this graph; no main connection crosses threads.
                    from LiuXin_alpha.core.ownership import owned_worker_library

                    with use_preferences(preferences):
                        return owned_worker_library(
                            runtime._catalogue_owner,
                            **worker_connection,
                            create=False,
                            backup=False,
                            enable_storage_manager=storage,
                            enable_maintenance=False,
                            storage_startup_on_add=True,
                            # One offline Store must not stop an audit of the
                            # others, or upkeep which reads no files at all.
                            strict_storage_manager_bootstrap=False,
                            repair_bootstrap_rows=False,
                            preferences=preferences,
                        )

                durable_jobs = DurableJobService(
                    path=ledger_path,
                    library_uuid=str(library.db.uuid),
                    open_library=open_worker_library,
                    open_outbox_library=lambda: open_worker_library(storage=False),
                )
        runtime = CoreRuntime(
            database_provider=database_provider,
            library=library,
            core_uuid=core_uuid,
            core_version=core_version,
            api_version=api_version,
            job_manager=job_manager,
            durable_jobs=durable_jobs,
            close_job_manager_on_shutdown=close_job_manager_on_shutdown,
            catalog=catalog,
            cache=cache,
            cache_type=cache_type,
            cache_kwargs=cache_kwargs,
            read_source=read_source,
            preferences=preferences,
            library_preferences=library_preferences,
            field_metadata=field_metadata,
            maintenance=maintenance,
            cache_allow_database_fallback=cache_allow_database_fallback,
            close_library_on_shutdown=False,
            close_cache_on_shutdown=None,
            library_services=library_services,
            providers=providers,
            provider_sources_directory=provider_sources_directory,
            plugin_manager=plugin_manager,
            plugin_preference_declarations=plugin_preference_declarations,
        )
        if durable_jobs is not None and start_jobs:
            durable_jobs.start()
        return runtime
    except BaseException as startup_error:
        failures: list[BaseException] = []
        if durable_jobs is not None:
            try:
                durable_jobs.stop(wait=True)
            except BaseException as error:
                failures.append(error)
        if library_services is not None:
            try:
                library_services._abort_startup()
            except BaseException as error:
                failures.append(error)
        if failures:
            from LiuXin_alpha.core.ownership import current_owner

            owner = current_owner()
            if owner is not None:
                owner._cleanup_failed = True
            raise BaseExceptionGroup(
                "Core factory startup and rollback failed",
                [startup_error, *failures],
            ) from None
        raise


def core_client(
    *,
    runtime: CoreRuntime | None = None,
    endpoint: str | None = None,
    timeout_seconds: float = 10.0,
    bearer_token: str | None = None,
) -> CoreClientAPI:
    """
    Wrap a supplied runtime in a local client or construct an unconnected HTTP client, requiring exactly one choice.

    A local client exposes only the client protocol, so holding it gives no
    access to the runtime's library, database or other internals. This is
    protocol discipline, not a security boundary: in-process code can still
    reach the runtime by other means.

    Selection tests ``None``, not truthiness. The remote constructor strips the
    endpoint's trailing slash and checks its HTTP(S) prefix; it does not verify
    reachability. Selecting a client neither transfers runtime ownership nor
    starts a server. A remote client's later shutdown call targets the server
    runtime, not merely a local connection.

    Example:
        >>> client = core_client(endpoint="http://127.0.0.1:8080/")
        >>> client.endpoint
        'http://127.0.0.1:8080'
        >>> core_client()
        Traceback (most recent call last):
        ...
        ValueError: Provide exactly one of `runtime` or `endpoint`.


    :param runtime: Existing in-process runtime to wrap in a ``LocalCoreClient``, with no health check.
    :param endpoint: HTTP(S) base URL for a new remote client, exclusive with ``runtime``.
    :param bearer_token: Optional HTTP server-role credential; unused for trusted local execution.
    :param timeout_seconds: Remote request timeout converted to float; ignored for a supplied runtime.
    :return: A LocalCoreClient over the supplied runtime, or a new RemoteCoreClient.
    :raises ValueError: Unless exactly one source is supplied, or if the remote endpoint prefix is invalid.
    """

    if (runtime is None) == (endpoint is None):
        raise ValueError("Provide exactly one of `runtime` or `endpoint`.")
    if runtime is not None:
        return LocalCoreClient(runtime)
    assert endpoint is not None
    return RemoteCoreClient(
        endpoint=endpoint,
        timeout_seconds=timeout_seconds,
        bearer_token=bearer_token,
    )


__all__ = [
    "core_client",
    "create_core",
]
