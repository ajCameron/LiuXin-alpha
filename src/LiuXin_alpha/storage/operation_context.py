"""Let a caller interrupt synchronous storage I/O, and let others work meanwhile.

Storage has no dependency on a job engine. A caller supplies a callback which may
raise before another chunk or publication; interruption does not imply rollback.

A caller which holds a lock that others need can also say how to let go of it. Storage
then does so wherever it moves or checks bytes. Whatever was looked up before may have
changed afterwards, so everything recorded after such a pause is checked again.
"""

from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from contextvars import ContextVar
from typing import Any, BinaryIO, Protocol, cast

_check: ContextVar[Callable[[], None] | None] = ContextVar(
    "storage_checkpoint", default=None
)


class Turn(Protocol):
    """A lock which the caller holds and others wait for."""

    def aside(self) -> AbstractContextManager[object]:
        """Give a context in which the lock is free, if it can be."""
        ...

    def give_way(self) -> None:
        """Let others in now, if they have waited for a while."""
        ...


_turn: ContextVar[Turn | None] = ContextVar("storage_turn", default=None)


def checkpoint() -> None:
    callback = _check.get()
    if callback is not None:
        callback()


def aside() -> AbstractContextManager[object]:
    """
    Do something slow which needs no catalogue, without holding up the caller's others.

    Nothing inside may use the catalogue. Ordinary callers hold nothing up, and for them
    this does nothing.

    Example:
        >>> with aside():
        ...     pass


    :return: Context for the slow work.
    """
    turn = _turn.get()
    return nullcontext() if turn is None else turn.aside()


def give_way() -> None:
    """
    Let the caller's others in between two pieces of work which both need the catalogue.

    For loops which do many small things. What was read before may have changed after.

    Example:
        >>> give_way()


    :return: None.
    """
    turn = _turn.get()
    if turn is not None:
        turn.give_way()


@contextmanager
def staying() -> Iterator[None]:
    """
    Keep what the caller holds, because something else is held which others may wait for.

    Somebody who has the caller's lock meanwhile could otherwise wait for that, while the
    caller waits to get its lock back.

    Example:
        >>> with staying(), aside():
        ...     pass


    :return: Context in which ``aside`` does nothing.
    """
    token = _turn.set(None)
    try:
        yield
    finally:
        _turn.reset(token)


@contextmanager
def taking_turns(turn: Turn) -> Iterator[None]:
    """
    Run storage operations while holding a lock which others need; see ``aside``.

    Example:
        >>> with taking_turns(turn):  # doctest: +SKIP
        ...     manager.verify_replica(replica_id)


    :param turn: The caller's lock.
    :return: Context for the operations.
    """
    token = _turn.set(turn)
    try:
        yield
    finally:
        _turn.reset(token)


@contextmanager
def operation_scope(callback: Callable[[], None]) -> Iterator[None]:
    token = _check.set(callback)
    try:
        yield
    finally:
        _check.reset(token)


class _CheckedReader:
    def __init__(self, source: BinaryIO):
        self.source = source
        self.callback = _check.get()

    def read(self, size: int = -1) -> bytes:
        if self.callback is not None:
            self.callback()
        return self.source.read(size)

    def __getattr__(self, name: str) -> Any:
        return getattr(self.source, name)


def checked_reader(source: BinaryIO) -> BinaryIO:
    """Check each delegated read while retaining the caller's stream ownership."""
    return source if _check.get() is None else cast(BinaryIO, _CheckedReader(source))
