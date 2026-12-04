"""Serialize composition changes without holding dispatch locks in plugin code."""

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from threading import RLock

_mutations = RLock()
_callbacks: ContextVar[int] = ContextVar("plugin_callback_depth", default=0)


@contextmanager
def callback_scope() -> Iterator[None]:
    """Mark synchronous plugin code, which may look up but may not replace hosts."""
    token = _callbacks.set(_callbacks.get() + 1)
    try:
        yield
    finally:
        _callbacks.reset(token)


@contextmanager
def mutation_scope() -> Iterator[None]:
    """Serialize host changes; reject recursive mutation from a plugin callback.

    Dispatch snapshots have their own short lock and never acquire this lock.
    Cleanup must run after leaving this scope and any ZIP loader transaction.
    """
    if _callbacks.get():
        raise RuntimeError("Plugin callbacks cannot mutate the plugin host.")
    with _mutations:
        yield
