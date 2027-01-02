"""Run a long storage or database operation as Core, letting others in whenever it can.

Most of these operations consist of short looks at the catalogue with slow work between
them: copying files, checking their digests, asking a network drive. So the job takes
Core's lock as any command does, and lets go of it for the slow work, which storage marks
with :func:`LiuXin_alpha.storage.operation_context.aside`. It uses Core's own library
rather than opening another copy of it.

Each time the lock is free, others may change anything. What they have to see of this
operation is published before, and the job's claim is checked after.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager, nullcontext
from typing import Any

from LiuXin_alpha.storage.operation_context import taking_turns

# Work which is not slow by itself lets others in after this many seconds.
TURN_SECONDS = 0.05


class Turn:
    """Core's lock, as one long operation holds it.

    Example:
        >>> with Turn(runtime, check).taken():  # doctest: +SKIP
        ...     runtime.library.storage.verify_replica(replica_id)

    :ivar runtime: The Core whose lock it is.
    """

    def __init__(self, runtime: Any, check: Callable[[], object]) -> None:
        """
        Prepare to hold a Core's lock.

        Example:
            >>> turn = Turn(runtime, lambda: None)  # doctest: +SKIP


        :param runtime: The Core which owns the catalogue, in this process.
        :param check: Raises if the operation may no longer change anything. Called with
            the lock held, each time it has been taken.
        :return: None.
        """
        self.runtime = runtime
        self._check = check
        self._since = 0.0

    @contextmanager
    def taken(self) -> Iterator[None]:
        """
        Hold the lock, except where storage or ``give_way`` lets go of it.

        Example:
            >>> with turn.taken():  # doctest: +SKIP
            ...     pass


        :return: Context for the operation.
        """
        from LiuXin_alpha.core.ownership import owner_scope, prepare_to_write

        owner = getattr(self.runtime, "_catalogue_owner", None)
        with owner_scope(owner), self.runtime._command_lock:
            self._begin()
            prepare_to_write(self.runtime)
            try:
                with taking_turns(self):
                    yield
            finally:
                self._publish()

    @contextmanager
    def shared(self) -> Iterator[None]:
        """
        Let others in during a query, which has the lock already.

        Example:
            >>> with turn.shared():  # doctest: +SKIP
            ...     pass


        :return: Context for the query's work.
        """
        self._since = time.monotonic()
        with taking_turns(self):
            yield

    @contextmanager
    def aside(self) -> Iterator[None]:
        """
        Let go of the lock for slow work which needs no catalogue.

        It stays held inside a transaction, or if the operation holds something else which
        a client may wait for while having this lock.

        Example:
            >>> with turn.aside():  # doctest: +SKIP
            ...     pass


        :return: Context for the slow work.
        """
        if not self._may_let_go():
            yield
            return
        self._publish()
        self.runtime._command_lock.release()
        try:
            yield
        finally:
            # Also after a failure, which the operation may be about to record.
            self.runtime._command_lock.acquire()
            self._begin()

    def give_way(self) -> None:
        """
        Let others in between two pieces of work, if this one has gone on for a while.

        Example:
            >>> turn.give_way()  # doctest: +SKIP


        :return: None.
        """
        if time.monotonic() - self._since >= TURN_SECONDS:
            with self.aside():
                pass

    def _begin(self) -> None:
        """Start a turn with the lock just taken: see that the operation may go on."""
        self._since = time.monotonic()
        self.runtime._check_catalogue_ownership("workers.long-operation")
        self._check()

    def _may_let_go(self) -> bool:
        """Tell whether nobody could wait for this thread while having the lock."""
        runtime = self.runtime
        manager = getattr(runtime.library, "storage", None)
        held = getattr(getattr(manager, "_lock", None), "_is_owned", None)
        return (
            runtime._command_lock._recursion_count() == 1
            and not (callable(held) and held())
            and runtime.database.macros.current_transaction_connection() is None
        )

    def _publish(self) -> None:
        """Show what was committed to Core's cache, before anybody else can look."""
        from LiuXin_alpha.core.workflow_context import without_cancellation

        owner = getattr(self.runtime, "_catalogue_owner", None)
        if owner is None or owner.catalogue_changed(self.runtime):
            with without_cancellation():
                self.runtime.services.reconcile({"source": "long_operation"})


def sharing(runtime: Any) -> AbstractContextManager[None]:
    """
    Let others in during a long query, if this is a Core which owns its library.

    Example:
        >>> from types import SimpleNamespace
        >>> with sharing(SimpleNamespace()):
        ...     pass


    :param runtime: The Core which answers the query.
    :return: Context for the query's work.
    """
    if getattr(runtime, "_catalogue_owner", None) is None:
        return nullcontext()

    def check() -> None:
        runtime._lifecycle.check_admission("storage.plan")

    return Turn(runtime, check).shared()


__all__ = ["TURN_SECONDS", "Turn", "sharing"]
