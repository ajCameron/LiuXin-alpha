"""
Report and refresh Core's cache and metadata read source.

Status reads describe the configured cache without loading it; reload and
refresh rebuild cached state from the database. Request shapes are declared by
the matching endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def cache_status(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Return the cache section of the composed services' description without reloading the cache.

    Describing all services may resolve other lazy service metadata; this is
    not a direct cache-only capability probe.

    Example:
        >>> status = cache_status(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose services supply the description mapping.
    :param query: Unused query envelope; no payload fields are consumed.
    :return: Shallow cache-description dictionary, including unconfigured-cache status.
    """
    del query
    return dict(runtime.services.describe()["cache"])


def cache_reload(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Reload the configured cache and then describe its current service status.

    Status description is a separate operation and can fail after reload has
    completed. An absent cache is an error, not a successful no-op.

    Example:
        >>> status = cache_reload(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing the optional cache and composed service description.
    :param command: Unused command envelope; no payload fields are consumed.
    :return: Shallow cache-description dictionary after reload returns.
    :raises CoreDispatchError: If no cache is configured.
    """
    del command
    cache = runtime.services.cache
    if cache is None:
        raise CoreDispatchError("Core has no configured cache.")
    cache.reload()
    return dict(runtime.services.describe()["cache"])


def read_source_refresh(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Ask services to refresh the selected read source and report its resulting type name.

    The refresh outcome is truth-tested without inferring success from source
    presence. Reading the source for its type occurs afterwards and may fail
    after the refresh operation has run.

    Example:
        >>> result = read_source_refresh(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose services own read-source refresh and selection.
    :param command: Unused command envelope; refresh accepts no payload options here.
    :return: Boolean refreshed outcome and the current read source's class name.
    """
    del command
    return {
        "refreshed": bool(runtime.services.refresh_read_source()),
        "source": type(runtime.services.read_source).__name__,
    }
