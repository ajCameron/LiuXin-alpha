"""
Shared continuation bindings; tokens remain implementation-owned.

A cursor is bound to a provider, operation, request scope and snapshot. These
helpers compute the scope and check the bindings, so an adapter never resumes
another request's token.

Example:
    >>> scope = request_scope("Austen")
    >>> check_cursor(None, provider_id="opds", operation="search", scope=scope)
"""

import hashlib
import json

from LiuXin_alpha.providers.api import Operation, ProviderCursor, ProviderCursorError
from LiuXin_alpha.providers.api.models import has_type


def request_scope(*parts: str) -> str:
    """
    Fingerprint exact request values, independently of page size.

    Values are hashed as given, so ``"Austen"`` and ``"austen"`` are different
    requests.

    Example:
        >>> request_scope("Austen") == request_scope("Austen"), request_scope("Austen") == request_scope("austen")
        (True, False)


    :param parts: Request values in a fixed order, such as an identifier's namespace and value.
    :return: Hex SHA-256 of the values' JSON encoding.
    """
    return hashlib.sha256(
        json.dumps(parts, ensure_ascii=True).encode("ascii")
    ).hexdigest()


def check_cursor(
    cursor: ProviderCursor | None,
    *,
    provider_id: str,
    operation: Operation,
    scope: str,
    snapshot_id: str | None = None,
) -> None:
    """
    Reject cross-source or cross-request continuation before invoking a source.

    A None cursor (the first page) always passes. The snapshot is compared only
    when one is given, so a live source without snapshots can still continue.

    Example:
        >>> from LiuXin_alpha.providers.api import ProviderCursor
        >>> cursor = ProviderCursor("opds", None, "search", request_scope("Austen"), "2")
        >>> check_cursor(cursor, provider_id="opds", operation="search", scope=request_scope("Brontë"))
        Traceback (most recent call last):
        LiuXin_alpha.providers.api.errors.ProviderCursorError: Continuation does not belong to this request or snapshot.


    :param cursor: Incoming continuation, or None.
    :param provider_id: Provider ID the cursor must carry.
    :param operation: Operation the cursor must carry.
    :param scope: Request fingerprint the cursor must carry.
    :param snapshot_id: Snapshot the cursor must carry, or None to skip that check.
    :return: None.
    :raises ProviderCursorError: If any binding differs.
    """
    if cursor is not None and (
        not has_type(cursor, ProviderCursor)
        or cursor.provider_id != provider_id
        or cursor.operation != operation
        or cursor.scope != scope
        or (snapshot_id is not None and cursor.snapshot_id != snapshot_id)
    ):
        raise ProviderCursorError(
            "Continuation does not belong to this request or snapshot."
        )
