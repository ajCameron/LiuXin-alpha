"""Shared continuation bindings; tokens remain implementation-owned."""

import hashlib
import json

from .api import Operation, ProviderCursor, ProviderCursorError
from .api.models import has_type


def request_scope(*parts: str) -> str:
    """Fingerprint exact request values, independently of page size."""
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
    """Reject cross-source or cross-request continuation before invoking a source."""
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
