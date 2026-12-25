"""Limit queued application calls before they wait on the shared database graph."""

from collections.abc import Callable, Iterable
from functools import wraps
from typing import Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.job_waits import is_wait
from LiuXin_alpha.core.lifecycle import CONTROL_OPERATIONS

SCAN_ROWS = 10_000
PAGE_ROWS = 1000
# In-process callers queue for a slot rather than failing while Core is merely busy.
QUEUE_SECONDS = 30.0


def bounded_values[T](values: Iterable[T], *, maximum: int = SCAN_ROWS) -> list[T]:
    """Buffer at most the scan budget, failing before projecting a partial result.

    Read one lookahead value to distinguish an exact-size result from overflow.
    The iterable owner retains responsibility for its own upstream buffering.
    """
    result: list[T] = []
    for value in values:
        if len(result) == maximum:
            raise CoreDispatchError(
                "Legacy scan exceeds its row budget; narrow the selection or use native metadata search",
                code="scan_limit_exceeded",
                details={"max_rows": maximum},
            )
        result.append(value)
    return result


def bounded_table_rows(
    source: Any, table: str, *, maximum: int = SCAN_ROWS
) -> list[Any]:
    """Bound legacy table hydration.

    An available count rejects oversized tables before materialization, then the
    table is read as one list: the same rows the count covers, sentinel rows
    included. The lazy row iterator skips IDs at or below zero, so it is used only
    for minimal injected read sources without a count, which are still bounded on
    consumption.
    """
    count = getattr(source, "get_record_count", None)
    lazy = not callable(count)
    if callable(count):
        total = count(table)
        if type(total) is not int or total < 0:
            raise TypeError("Table reader returned an invalid row count")
        if total > maximum:
            raise CoreDispatchError(
                "Legacy table scan exceeds its row budget; use native metadata search",
                code="scan_limit_exceeded",
                details={"table": table, "max_rows": maximum},
            )
    try:
        values = source.get_all_rows(table, iterator_return=lazy)
    except TypeError:
        values = source.get_all_rows(table)
    return bounded_values(values, maximum=maximum)


def bounded_dispatch(function: Callable[..., Any]) -> Callable[..., Any]:
    """Admit at most 32 ordinary calls; independent liveness/cancellation bypass it."""

    @wraps(function)
    def call(runtime: Any, envelope: Any, **kwargs: Any) -> Any:
        name = str(envelope.name).strip().lower()
        lifecycle = runtime._lifecycle
        if is_wait(name) or lifecycle.depth:
            # A wait only observes a job, so it must not consume the capacity which
            # that job's own submissions need. A nested call already holds a slot.
            with lifecycle.admission(name):
                return function(runtime, envelope, **kwargs)
        if name in CONTROL_OPERATIONS:
            slots, patience = runtime._control_slots, 0.0
        else:
            slots, patience = runtime._dispatch_slots, QUEUE_SECONDS
        if not slots.acquire(timeout=patience):
            raise CoreDispatchError(
                "Core application queue is full; retry with the same command ID",
                code="busy",
            )
        try:
            with lifecycle.admission(name):
                return function(runtime, envelope, **kwargs)
        finally:
            slots.release()

    return call


def validate_input(value: object) -> None:
    """Apply the wire budgets before effects and expose a structured rejection."""
    from LiuXin_alpha.core.wire import CoreWireError, to_wire

    try:
        to_wire(value, max_bytes=4 * 1024 * 1024)
    except CoreWireError as error:
        raise CoreDispatchError(str(error), code="invalid_payload") from error
