"""Isolate the process plugin runtime in tests without republishing retired plugins."""

from collections.abc import Iterator
from contextlib import contextmanager

from LiuXin_alpha.file_formats import plugin_runtime


@contextmanager
def isolated_plugin_runtime() -> Iterator[None]:
    """
    Reset the plugin runtime for one test, then restore only a borrowed fleet.

    ``reset_plugins`` retires a fleet the runtime owns. Binding that fleet again
    afterwards would publish retired instances, and every later metadata read or
    write would fail with "Plugin instance has been retired". A host-bound
    (borrowed) fleet is not retired by a reset, so it is rebound; otherwise the
    runtime stays reset and the next operation composes a fresh fleet.

    Example:
        >>> with isolated_plugin_runtime():  # doctest: +SKIP
        ...     plugin_runtime.bind_plugins([plugin])

    :return: A context manager; the runtime is reset while it is open.
    """
    previous = plugin_runtime._initialized_plugins
    borrowed = previous is not None and not plugin_runtime._owned_plugins
    plugin_runtime.reset_plugins()
    try:
        yield
    finally:
        plugin_runtime.reset_plugins()
        if borrowed:
            plugin_runtime.bind_plugins(previous)
