"""
Classify method names for automatic Core proxy command/query routing.

The shared exact-name/prefix lists are a naming heuristic, not authorization,
effect analysis, or proof that a method classified as a query cannot write.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass


@dataclass(frozen=True)
class OutsideLock:
    """
    Let a handler do slow I/O after dispatch releases the command lock.

    The handler first resolves whatever it needs from the shared service graph, then
    returns the remaining work. That work must not touch the shared database, caches
    or services. Teardown still waits for it, and its errors are classified like the
    handler's own.

    With ``finish``, dispatch takes the lock again and passes it the work's result, so
    an operation can fetch from a slow source and then use the catalogue. Other calls
    may run in between, so check the catalogue in ``finish``, not before. A command
    must defer before its first effect, and cannot when its journal is transactional.
    Its identity is already reserved, so a repeat sent meanwhile is told to inspect
    the outcome rather than waiting for it.

    Example:
        >>> OutsideLock(lambda: "bytes").work()
        'bytes'
    """

    work: Callable[[], Any]
    finish: Callable[[Any], object] | None = None


WRITE_PREFIXES = (
    "add",
    "create",
    "delete",
    "dirty",
    "dupe",
    "ensure",
    "interlink",
    "link",
    "lock",
    "persist",
    "publish",
    "refresh",
    "register",
    "remove",
    "set",
    "shutdown",
    "sync",
    "unlink",
    "update",
)

WRITE_EXACT = {
    "backup",
    "bootstrap_storage_manager",
    "close",
}


def looks_like_write_method(method_name: str) -> bool:
    """
    Match a stripped lowercase method name against known write names or prefixes.

    Prefixes need no separator or word boundary, so names such as ``address``
    match ``add``. An unrecognized name is classified as read-like without
    inspecting its implementation.

    Example:
        >>> looks_like_write_method(" Update_title "), looks_like_write_method("get_title")
        (True, False)
        >>> looks_like_write_method("address")
        True


    :param method_name: Name stringified, stripped, and lowercased before classification.
    :return: ``True`` for an exact write name or any recognized prefix, otherwise ``False``.
    """
    token = str(method_name).strip().lower()
    if token in WRITE_EXACT:
        return True
    return token.startswith(WRITE_PREFIXES)


__all__ = [
    "OutsideLock",
    "WRITE_EXACT",
    "WRITE_PREFIXES",
    "looks_like_write_method",
]
