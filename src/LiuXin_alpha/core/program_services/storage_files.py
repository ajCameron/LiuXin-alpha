"""
List, read and write Stores and the files registered in them, for Core.

Store and file records come from the library's storage manager; byte reads
and writes go through it as well. Writes reconcile Core's caches afterwards.
Request shapes are declared by the matching endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

import base64
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any
from uuid import UUID

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.execution_bounds import (
    PAGE_ROWS,
    bounded_values,
)
from LiuXin_alpha.core.payloads import boolean, optional_int
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.payloads import required_text as _required_text
from LiuXin_alpha.core.program_services.payloads import _mapping, _payload

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime


def _store_record(store: Any, *, refresh: bool) -> dict[str, Any]:
    """
    Snapshot a Store's configuration reference and status for an application response.

    Configuration is fetched before status. Errors propagate; neither value
    is converted to wire form or copied deeply in this helper.

    Example:
        >>> record = _store_record(store, refresh=False)  # doctest: +SKIP


    :param store: Store exposing configuration and a status(refresh=...) method.
    :param refresh: Whether to request refreshed status from the Store implementation.
    :return: UUID/name/kind/root labels plus the original configuration and returned status objects.
    """
    configuration = store.configuration
    status = store.status(refresh=refresh)
    return {
        "store_uuid": configuration.store_uuid,
        "store_name": configuration.store_name,
        "store_kind": configuration.store_kind,
        "store_root_uri": configuration.store_root_uri,
        "configuration": configuration,
        "status": status,
    }


def _location_record(library: Any, location: Any) -> dict[str, Any]:
    """
    Describe a storage location using independent best-effort Store-name and stat lookups.

    Ordinary name-lookup errors yield store_name=None; ordinary stat errors
    yield exists=False and unknown size/digest/version. Thus exists=False is
    not proof of absence. Attributes on a returned non-None stat object are
    accessed outside the error handler and may still raise.

    Example:
        >>> from types import SimpleNamespace
        >>> from unittest.mock import Mock
        >>> library = Mock()
        >>> library.get_store.side_effect = LookupError("unavailable")
        >>> library.storage.stat.return_value = None
        >>> location = SimpleNamespace(store_ref="store-1", key="book.epub")
        >>> record = _location_record(library, location)
        >>> record["store_name"], record["exists"], record["size"]
        (None, False, None)


    :param library: Library supporting Store resolution and storage.stat(location).
    :param location: Object exposing store_ref and key; these attributes are not validated or suppressed.
    :return: Location labels and best-effort file observations, without reading file content.
    """
    try:
        store = library.get_store(location.store_ref)
        store_name = store.configuration.store_name
    except Exception:
        store_name = None
    try:
        info = library.storage.stat(location)
    except Exception:
        info = None
    return {
        "store_uuid": location.store_ref,
        "store_name": store_name,
        "key": location.key,
        "exists": info is not None,
        "size": None if info is None else info.size,
        "digest": None if info is None else info.digest,
        "version": None if info is None else info.version,
    }


def _store_argument(library: Any, value: Any) -> Any:
    """
    Resolve an optional Store UUID, falling back to a unique exact name on type/value errors.

    None or empty text selects no Store. UUID conversion and get_store share
    the same TypeError/ValueError handler; other lookup errors propagate without
    a name retry. Names are stringified but not stripped or case-normalized.
    Multiple name matches are rejected just like no match.

    Example:
        >>> _store_argument(object(), None) is None
        True


    :param library: Library exposing get_store(UUID) and iter_stores() for name fallback.
    :param value: Optional UUID-like value or exact Store name, not a numeric database row selector.
    :return: Resolved Store or None when no preference was supplied.
    :raises CoreDispatchError: If name fallback finds zero or multiple matching Stores.
    """
    if value in (None, ""):
        return None
    try:
        return library.get_store(UUID(str(value)))
    except TypeError, ValueError:
        matches = [
            store
            for store in library.iter_stores()
            if store.configuration.store_name == str(value)
        ]
        if len(matches) == 1:
            return matches[0]
        raise CoreDispatchError(f"Unknown Store: {value!r}.") from None


def storage_stores_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Describe all library Stores in iteration order, optionally refreshing each status.

    Status lookup is not best-effort: failure on one Store aborts the list.
    No sorting or pagination is added, and raw configuration/status values are
    retained for the outer wire layer.

    Example:
        >>> stores = storage_stores_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose library enumerates configured Stores.
    :param query: Query with optional truth-tested refresh switch, defaulting to False.
    :return: Store description list and its count after all descriptions succeed.
    """
    payload = _payload(query)
    records = [
        _store_record(
            store,
            refresh=boolean(payload, "refresh", False),
        )
        for store in runtime.services.library.iter_stores()
    ]
    return {
        "stores": records,
        "count": len(records),
    }


def storage_files_list(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Scan at most 10,000 managed files and return an iteration-ordered page.

    Limit defaults to 100 and offset to zero, with nonnegative values and no
    upper cap of 1,000. Explicit None becomes zero. A zero limit still enumerates all
    files before producing the count; no extra sorting or asset projection occurs.

    Example:
        >>> page = storage_files_list(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose library provides iter_files().
    :param query: Query carrying optional limit and offset page bounds.
    :return: Raw file/asset values in files, pre-page total_count, limit, and offset.
    """
    payload = _payload(query)
    limit = int(optional_int(payload, "limit", default=100, minimum=0) or 0)
    offset = int(optional_int(payload, "offset", default=0, minimum=0) or 0)
    limit = min(limit, PAGE_ROWS)
    assets = bounded_values(runtime.services.library.iter_files())
    return {
        "files": [asset for asset in assets[offset : offset + limit]],
        "total_count": len(assets),
        "limit": limit,
        "offset": offset,
    }


def storage_file_locate(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Locate one managed Asset with an optional Store preference and describe its selected location.

    Store selection accepts UUID or a unique exact name despite the store_uuid
    field label. Resolution errors propagate; subsequent location stat errors
    are represented by the helper's best-effort exists=False observation.

    Example:
        >>> result = storage_file_locate(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime whose library resolves managed Assets and Store preferences.
    :param query: Query with required asset_id and optional store_uuid selector.
    :return: Dictionary containing the selected location's labels and best-effort stat fields.
    """
    payload = _payload(query)
    library = runtime.services.library
    store = _store_argument(library, payload.get("store_uuid"))
    location = library.locate_file(
        _required_int(payload, "asset_id"),
        store=store,
    )
    return {
        "location": _location_record(library, location),
    }


def storage_file_read(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Locate a managed Asset and read at most one MiB of complete content.

    Location/stat and reading are separate observations, not an atomic snapshot.
    A failed stat can report exists=False even when the subsequent read succeeds.
    Oversized content fails with a range-read instruction. The adapter does not
    encode the returned bytes; the wire owner performs that conversion.

    Example:
        >>> result = storage_file_read(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing library location and content-reading operations.
    :param query: Query with asset_id and optional UUID/exact-name store_uuid preference.
    :return: Best-effort location record and the library's read_file content value.
    """
    payload = _payload(query)
    library = runtime.services.library
    store = _store_argument(library, payload.get("store_uuid"))
    asset_id = _required_int(payload, "asset_id")
    location = library.locate_file(
        asset_id,
        store=store,
    )
    from LiuXin_alpha.core.acquisition_ranges import read_small_location

    if not runtime._content_slots.acquire(blocking=False):
        raise CoreDispatchError("All content readers are busy", code="busy")
    try:
        return {
            "location": _location_record(library, location),
            "content": read_small_location(library.storage, location),
        }
    finally:
        runtime._content_slots.release()


def storage_store_save(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Save a Store row through the library and reconcile the returned administrative receipt.

    The library owns Store validation and persistence. No additional Store
    startup or status refresh is performed by this handler after saving.

    Example:
        >>> receipt = storage_store_save(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime exposing Store-row persistence and read-side reconciliation.
    :param command: Command containing a required Mapping store payload.
    :return: Reconciled receipt containing the library's saved Store-row value.
    """
    row = runtime.services.library.save_store_row(
        store_payload=_mapping(_payload(command), "store"),
    )
    return runtime.services.reconcile(
        {
            "store": row,
        },
    )


def storage_refresh(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Rebuild or extend library storage registration according to truth-tested refresh switches.

    startup_on_add, include_offline, and strict default False; clear_existing
    defaults True. refreshed=True means refresh_storage returned, even when
    its report describes partial failures. No separate cache reconciliation runs.

    Example:
        >>> result = storage_refresh(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose library owns Store discovery and refresh lifecycle.
    :param command: Command with optional startup_on_add, include_offline, clear_existing, and strict switches.
    :return: Library refresh report and refreshed=True after successful delegation.
    """
    payload = _payload(command)
    report = runtime.services.library.refresh_storage(
        startup_on_add=boolean(payload, "startup_on_add", False),
        include_offline=boolean(payload, "include_offline", False),
        clear_existing=boolean(payload, "clear_existing", True),
        strict=boolean(payload, "strict", False),
    )
    return {
        "report": report,
        "refreshed": True,
    }


def storage_file_put(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Decode strict base64 content, add a managed file, and report its resolved replica and location.

    Encoded text is stripped and must be nonempty, so the empty base64 encoding
    is rejected. No decoded-size cap is imposed. Metadata is None or a shallow
    Mapping copy; name/original_name/media_type are None for absent or empty
    values, otherwise unstripped text. Store selection supports UUID or exact name.

    Addition precedes replica resolution and location reporting. Failure in
    those later steps can leave an already stored file; this adapter performs
    no compensating deletion or separate cache reconciliation.

    Example:
        >>> receipt = storage_file_put(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime providing library file addition and storage replica resolution.
    :param command: Command with content_base64 and optional metadata, store_uuid, name, original_name, and media_type.
    :return: Created asset value, selected replica_id, best-effort location, and decoded content size in bytes.
    :raises CoreDispatchError: If base64, metadata, or Store selector validation fails.
    """
    payload = _payload(command)
    encoded = _required_text(payload, "content_base64")
    try:
        content = base64.b64decode(encoded, validate=True)
    except Exception as exc:
        raise CoreDispatchError("`content_base64` is not valid base64.") from exc
    metadata = payload.get("metadata")
    if metadata is not None and not isinstance(metadata, Mapping):
        raise CoreDispatchError("`metadata` must be an object or null.")
    library = runtime.services.library
    store = _store_argument(library, payload.get("store_uuid"))
    asset = library.add_file(
        content,
        metadata=None if metadata is None else dict(metadata),
        store=store,
        name=(None if payload.get("name") in (None, "") else str(payload["name"])),
        original_name=(
            None
            if payload.get("original_name") in (None, "")
            else str(payload["original_name"])
        ),
        media_type=(
            None
            if payload.get("media_type") in (None, "")
            else str(payload["media_type"])
        ),
    )
    resolution = library.storage.resolve_digital_asset(
        asset.digital_asset_id,
        preferred_store_ref=(None if store is None else store.store_ref),
    )
    return {
        "asset": asset,
        "replica_id": resolution.replica_record.replica_id,
        "location": _location_record(library, resolution.location),
        "size": len(content),
    }


def storage_file_delete(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Delete a managed replica through the library and report whether bytes or registration were removed.

    The selector is replica_id, not an Asset ID or arbitrary filesystem path.
    deleted is true when either bytes_deleted or replica_forgotten is truthy;
    callers need the retained report to distinguish these outcomes. No extra
    confirmation field or service reconciliation is applied here.

    Example:
        >>> receipt = storage_file_delete(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime whose library owns managed replica deletion policy.
    :param command: Command containing a required integer replica_id.
    :return: Replica ID, combined deleted flag, and the library's detailed deletion report.
    """
    payload = _payload(command)
    replica_id = _required_int(payload, "replica_id")
    report = runtime.services.library.delete_file(replica_id)
    return {
        "replica_id": replica_id,
        "deleted": bool(report.bytes_deleted or report.replica_forgotten),
        "report": report,
    }
