"""Passive, serializable descriptions shared by plugin management adapters."""

from dataclasses import dataclass
from typing import Literal
from urllib.parse import quote

from LiuXin_alpha.plugins.availability import PluginObservation


def plugin_id(family: str, name: str) -> str:
    """Encode an exact domain name in a stable, unambiguous management identity."""
    return family + ":" + quote(name, safe="")


@dataclass(frozen=True, slots=True)
class PluginDescription:
    """Separate installation, desired policy and observed runtime evidence.

    Unknown runtime state is deliberate: listing must not probe implementations.
    ``parent_id`` links an instance to its contribution, or a contribution to its
    distribution. Unsupported management actions are absent from ``actions``.
    """

    id: str
    name: str
    family: str
    kind: Literal["distribution", "contribution", "instance"] = "contribution"
    parent_id: str | None = None
    origin: str = "bundled"
    version: str | None = None
    installed: bool = True
    enabled: bool | None = None
    available: bool | None = None
    runtime_state: str = "unknown"
    scope: str = "diagnostic"
    capabilities: tuple[str, ...] = ()
    actions: tuple[str, ...] = ()
    reason: str | None = None
    support_status: Literal["native", "compatibility", "unavailable", "retired"] = (
        "native"
    )
    observations: tuple[PluginObservation, ...] = ()


class PluginManagementError(ValueError):
    """A safe operator-facing rejection with a stable transport error code."""

    def __init__(self, message: str, code: str = "invalid_payload") -> None:
        super().__init__(message)
        self.code = code
