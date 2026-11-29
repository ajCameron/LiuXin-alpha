"""Translate explicit Core queries into source-neutral Provider reads.

No catalogue promotion, storage acquisition or plugin discovery happens here.
Wire references and tokens are parsed without trimming source-owned text.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.providers.api import (
    ExternalIdentifier,
    ProviderCursor,
    ProviderError,
    ProviderRecordRef,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def _object(payload: Mapping[str, Any], name: str) -> dict[str, Any]:
    value = payload.get(name)
    if not isinstance(value, Mapping) or any(not isinstance(key, str) for key in value):
        raise CoreDispatchError(
            f"{name} must be an object with string keys.",
            code="invalid_payload",
            details={"parameter": name},
        )
    return dict(value)


def providers_query(runtime: CoreRuntime, query: CoreQuery) -> object:
    """Dispatch validated provider reads and preserve stable domain error codes.

    :param runtime: Runtime holding explicitly configured, borrowed providers.
    :param query: Named Provider query with typed references and bounded page intent.
    :return: Passive descriptors, a source record, or a page of source assertions.
    """
    registry = runtime.providers
    payload = query.payload
    name = str(query.name).strip().lower()
    try:
        if name == "providers.list":
            return {"providers": registry.descriptions()}
        if name == "providers.describe":
            return registry.describe(payload["provider_id"])
        if name == "providers.get_record":
            return registry.get_record(ProviderRecordRef(**_object(payload, "ref")))
        cursor = (
            None
            if payload.get("cursor") is None
            else ProviderCursor(**_object(payload, "cursor"))
        )
        limit = payload.get("limit", 100)
        if name == "providers.search":
            return registry.search(
                payload["provider_id"], payload["query"], cursor=cursor, limit=limit
            )
        if name == "providers.lookup":
            return registry.lookup(
                payload["provider_id"],
                ExternalIdentifier(**_object(payload, "identifier")),
                cursor=cursor,
                limit=limit,
            )
        if name == "providers.enumerate":
            return registry.enumerate_records(
                payload["provider_id"], cursor=cursor, limit=limit
            )
        if name == "providers.assets":
            return registry.assets(
                ProviderRecordRef(**_object(payload, "ref")), cursor=cursor, limit=limit
            )
        raise CoreDispatchError("Unknown Provider query.")
    except ProviderError as exc:
        raise CoreDispatchError(str(exc), code=exc.code) from exc
    except (TypeError, ValueError, KeyError) as exc:
        # Adapter exceptions have already been classified by ProviderRegistry;
        # only request construction/validation reaches this branch.
        raise CoreDispatchError(
            "Invalid Provider request.", code="invalid_payload"
        ) from exc
