"""Retain bounded, safe observations without importing or probing plugin code."""

from dataclasses import dataclass
from threading import RLock
from typing import Literal


@dataclass(frozen=True, slots=True)
class PluginObservation:
    """Separate discovery, initialization and cleanup evidence for one identity."""

    identity: str
    phase: Literal["discovery", "initialization", "shutdown"]
    state: str
    error_type: str | None = None
    reason: str | None = None


_lock = RLock()
_observations: dict[tuple[str, str], PluginObservation] = {}


def observe(
    identity: str,
    phase: Literal["discovery", "initialization", "shutdown"],
    state: str,
    *,
    error: BaseException | None = None,
    reason: str | None = None,
) -> None:
    """Keep the latest observation per identity/phase; never retain error text.

    Callers supply static, operator-safe reason strings. History is bounded even
    when a process repeatedly loads new external contributions.
    """
    observation = PluginObservation(
        identity, phase, state, None if error is None else type(error).__name__, reason
    )
    with _lock:
        key = identity, phase
        _observations.pop(key, None)
        _observations[key] = observation
        while len(_observations) > 4096:
            del _observations[next(iter(_observations))]


def observations() -> tuple[PluginObservation, ...]:
    """Return an immutable snapshot without discovering additional plugins."""
    with _lock:
        return tuple(_observations.values())


def import_failed(declaration: str, error: BaseException) -> None:
    observe(
        declaration,
        "discovery",
        "import_failed",
        error=error,
        reason="Bundled plugin could not be imported",
    )
