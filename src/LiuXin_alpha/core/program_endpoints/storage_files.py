"""
Declare Core routes for Stores and the files registered in them.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.storage_files``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
    field,
)
from LiuXin_alpha.core.program_endpoints.handlers import StorageFileHandlers


def install_queries(
    api: StorageFileHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the Store and file listing, location and read routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        4


    :param api: Facade supplying the Store and stored-file query handlers bound below.
    :param runtime: Registrar receiving these 4 query routes with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "storage.stores.list",
        api.storage_stores_list,
        summary="List Core-managed stores and their current status.",
        payload_fields=(field("refresh", field_type="boolean"),),
        tags=("storage", "read"),
        remote_capabilities=("admin",),
    )
    query(
        "storage.files.list",
        api.storage_files_list,
        summary="List Core-managed Digital Assets with pagination.",
        payload_fields=(
            field("limit", field_type="integer"),
            field("offset", field_type="integer"),
        ),
        tags=("storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "storage.file.locate",
        api.storage_file_locate,
        summary="Resolve one Digital Asset to a Core-managed Location.",
        payload_fields=(
            field("asset_id", required=True, field_type="integer"),
            field("store_uuid", field_type="string|null"),
        ),
        tags=("storage", "read"),
        remote_capabilities=("read",),
    )
    query(
        "storage.file.read",
        api.storage_file_read,
        summary="Read one Core-managed file as a wire-encoded byte value.",
        payload_fields=(
            field("asset_id", required=True, field_type="integer"),
            field("store_uuid", field_type="string|null"),
        ),
        tags=("storage", "read"),
        remote_capabilities=("read",),
    )


def install_commands(
    api: StorageFileHandlers, runtime: ProgramEndpointRegistrar
) -> None:
    """
    Install the Store save, storage refresh and file write routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        4


    :param api: Facade supplying the Store and stored-file command handlers bound below.
    :param runtime: Registrar receiving these 4 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    command(
        "storage.store.save",
        api.storage_store_save,
        summary="Create or update a storage configuration row.",
        payload_fields=(field("store", required=True, field_type="object"),),
        tags=("storage", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.refresh",
        api.storage_refresh,
        summary="Refresh Core's storage manager from canonical rows.",
        payload_fields=(
            field("startup_on_add", field_type="boolean"),
            field("include_offline", field_type="boolean"),
            field("clear_existing", field_type="boolean"),
            field("strict", field_type="boolean"),
        ),
        tags=("storage", "lifecycle", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.file.put",
        api.storage_file_put,
        summary="Store a base64-encoded file through Core's storage policy.",
        payload_fields=(
            field("content_base64", required=True, field_type="string"),
            field("metadata", field_type="object"),
            field("store_uuid", field_type="string|null"),
            field("name", field_type="string|null"),
            field("original_name", field_type="string|null"),
            field("media_type", field_type="string|null"),
        ),
        tags=("storage", "files", "write"),
        remote_capabilities=("admin",),
    )
    command(
        "storage.file.delete",
        api.storage_file_delete,
        summary="Delete one exact Replica and retain its tombstone.",
        payload_fields=(field("replica_id", required=True, field_type="integer"),),
        tags=("storage", "files", "write"),
        remote_capabilities=("admin",),
    )
