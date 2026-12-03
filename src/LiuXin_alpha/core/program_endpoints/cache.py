"""
Declare Core routes for cache status, cache reload and read-source refresh.

Each registration binds a route name to its handler with a summary, payload
fields, tags and the capability a remote caller needs (see ``common``). Nothing
runs at registration; the handlers live in ``program_services.cache``.
"""

from __future__ import annotations

from LiuXin_alpha.core.program_endpoints.common import (
    ProgramEndpointRegistrar,
)
from LiuXin_alpha.core.program_endpoints.handlers import CacheHandlers


def install_queries(api: CacheHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """
    Install the cache status route.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_queries(Mock(), registrar)
        >>> registrar.register_query_handler.call_count
        1


    :param api: Facade supplying the cache and read-source query handlers bound below.
    :param runtime: Registrar receiving these 1 query route with their summaries, fields, tags and remote capabilities.
    :return: None once every query is registered; an error leaves earlier registrations in place.
    """

    query = runtime.register_query_handler

    query(
        "cache.status",
        api.cache_status,
        summary="Describe Core's optional modern cache.",
        tags=("cache", "read"),
        remote_capabilities=("read",),
        requirements=("Cache status depends on the configured cache.",),
    )


def install_commands(api: CacheHandlers, runtime: ProgramEndpointRegistrar) -> None:
    """
    Install the cache reload and read-source refresh routes.

    Example:
        >>> from unittest.mock import Mock
        >>> registrar = Mock()
        >>> install_commands(Mock(), registrar)
        >>> registrar.register_command_handler.call_count
        2


    :param api: Facade supplying the cache and read-source command handlers bound below.
    :param runtime: Registrar receiving these 2 command routes with their summaries, fields, tags and remote capabilities.
    :return: None once every command is registered; an error leaves earlier registrations in place.
    """

    command = runtime.register_command_handler

    command(
        "cache.reload",
        api.cache_reload,
        summary="Reload Core's configured modern cache.",
        tags=("cache", "lifecycle", "write"),
        remote_capabilities=("admin",),
        requirements=("Requires a configured cache.",),
    )
    command(
        "read-source.refresh",
        api.read_source_refresh,
        summary="Refresh Core's selected application read source.",
        tags=("read", "cache", "lifecycle"),
        remote_capabilities=("admin",),
    )
