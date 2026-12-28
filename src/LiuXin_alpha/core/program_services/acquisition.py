"""
Resolve, read and redirect to a Work's files and cover for Core clients.

Acquisition trusts stored paths and URLs and uses redirects or whole-byte reads
without a size cap, path-confinement policy, or independent Replica
verification. Request shapes are declared by the ``browse`` endpoint provider.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

import mimetypes
from collections.abc import Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urljoin

from LiuXin_alpha.core.acquisition_ranges import shares_reads, store_reader
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import required_int as _required_int
from LiuXin_alpha.core.program_services.browse_rows import (
    get_row,
    primary_text,
    related_rows,
)
from LiuXin_alpha.core.program_services.payloads import _payload
from LiuXin_alpha.core.program_services.work_files import legacy_file_record, work_files
from LiuXin_alpha.core.queries import CoreQuery
from LiuXin_alpha.storage.api.storage_manager_api import READABLE_REPLICA_STATES
from LiuXin_alpha.storage.utils.store_configuration import store_configuration_from_row

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def _store_row(
    runtime: CoreRuntime,
    store_id: Any,
) -> dict[str, Any] | None:
    """
    Prefer a portable stores-row macro lookup, then fall back to the read source if unsupported or absent.

    Macro exceptions propagate rather than triggering fallback. The macro receives
    store_id unchanged; only the read-source fallback int-converts it.

    Example:
        >>> from unittest.mock import Mock
        >>> _store_row(Mock(), None) is None
        True


    :param runtime: Runtime providing optional macro get_row and read-source row lookup; unused for store_id=None.
    :param store_id: Store row identity, or None to return absence without touching the runtime.
    :return: Shallow Store row dictionary, or None when no source returns a row.
    """
    if store_id is None:
        return None
    macros = getattr(runtime.database, "macros", None)
    if macros is not None and callable(getattr(macros, "get_row", None)):
        row = macros.get_row("stores", store_id, id_column="store_id")
        if row is not None:
            return dict(row)
    return get_row(runtime, "stores", int(store_id))


def _resolution(
    runtime: CoreRuntime,
    *,
    kind: str,
    row: Mapping[str, Any],
) -> dict[str, Any]:
    """
    Choose a redirect, Core delivery hint, or unavailable result from a resource row's stored location fields.

    Legacy/image HTTP(S) sources take precedence over existing local paths, then
    Store/key resolution. Replicas use Store/key only. HTTP(S) Store roots use
    urljoin, which can let an absolute key replace the root; URLs are not fetched
    or validated. A non-HTTP Store/key pair is marked readable without a backend
    probe, so readable=True does not guarantee a subsequent byte read succeeds.

    Example:
        >>> from unittest.mock import Mock
        >>> result = _resolution(Mock(), kind="legacy-file", row={"file_id": 7, "file_source": "https://example.test/book.epub"})
        >>> result["delivery"], result["readable"]
        ('redirect', False)


    :param runtime: Runtime used for Store lookup if direct URL/local-path hints do not resolve the resource.
    :param kind: Exact legacy-file, replica, or image token; this helper does not normalize it.
    :param row: Resource mapping supplying naming and trusted path/URL/Store-key hints.
    :return: Kind/ID/name and delivery/readable fields, plus redirect location or Store/key details where applicable.
    :raises CoreDispatchError: If kind is unsupported; local-path or Store lookup errors may also propagate.
    """
    local_paths: tuple[Any, ...]
    remote_urls: tuple[Any, ...]
    if kind == "legacy-file":
        file_id = row.get("file_id")
        name = legacy_file_record(row)["name"]
        store_id = row.get("file_store_id")
        storage_key = row.get("file_storage_key")
        local_paths = (row.get("file_original_path"), row.get("file_path"))
        remote_urls = (row.get("file_source"), row.get("file_original_path"))
    elif kind == "replica":
        file_id = row.get("asset_replica_id")
        name = (
            row.get("asset_replica_name")
            or row.get("asset_replica_storage_key")
            or "asset.bin"
        )
        store_id = row.get("asset_replica_store_id")
        storage_key = row.get("asset_replica_storage_key")
        local_paths = ()
        remote_urls = ()
    elif kind == "image":
        file_id = row.get("image_id")
        name = (
            row.get("image_name")
            or row.get("image_original_name")
            or row.get("image_storage_key")
            or "cover.bin"
        )
        store_id = row.get("image_store_id")
        storage_key = row.get("image_storage_key")
        local_paths = (row.get("image_original_path"), row.get("image_path"))
        remote_urls = (row.get("image_source"), row.get("image_original_path"))
    else:
        raise CoreDispatchError(f"Unknown acquisition kind `{kind}`.")

    for value in remote_urls:
        url = str(value or "").strip()
        if url.startswith(("http://", "https://")):
            return {
                "kind": kind,
                "id": file_id,
                "name": str(name),
                "delivery": "redirect",
                "location": url,
                "readable": False,
            }
    for value in local_paths:
        path = Path(str(value or "").strip())
        if str(value or "").strip() and path.is_file():
            return {
                "kind": kind,
                "id": file_id,
                "name": str(name),
                "delivery": "core",
                "readable": True,
            }
    store = _store_row(runtime, store_id)
    if store is not None and storage_key:
        root = str(store.get("store_root_uri") or store.get("store_url") or "").strip()
        if root.startswith(("http://", "https://")):
            base = root if root.endswith("/") else root + "/"
            return {
                "kind": kind,
                "id": file_id,
                "name": str(name),
                "delivery": "redirect",
                "location": urljoin(base, str(storage_key)),
                "readable": False,
            }
        return {
            "kind": kind,
            "id": file_id,
            "name": str(name),
            "delivery": "core",
            "readable": True,
            "store_id": store_id,
            "storage_key": storage_key,
        }
    return {
        "kind": kind,
        "id": file_id,
        "name": str(name),
        "delivery": "unavailable",
        "readable": False,
    }


def _resource_row(
    runtime: CoreRuntime,
    *,
    kind: str,
    resource_id: int,
) -> dict[str, Any] | None:
    """
    Read a supported acquisition row from the read source for legacy files/images or macros for Replicas.

    Missing capability is treated as absence, while call and row-conversion errors
    propagate. Kind selection does not check availability or ownership of the bytes.

    Example:
        >>> row = _resource_row(runtime, kind="replica", resource_id=7)  # doctest: +SKIP


    :param runtime: Runtime providing read-source row access and optional Replica-table macros.
    :param kind: Exact legacy-file, image, or replica token.
    :param resource_id: Identity forwarded to the selected lookup without further conversion.
    :return: Shallow resource row or None for absent rows/unsupported lookup capability.
    :raises CoreDispatchError: If the kind token is unknown.
    """
    if kind == "legacy-file":
        return get_row(runtime, "files", resource_id)
    if kind == "image":
        row = get_row(runtime, "images", resource_id)
        return None if row is None else _placed_image(runtime, row)
    if kind == "replica":
        macros = getattr(runtime.database, "macros", None)
        if macros is None or not callable(getattr(macros, "get_row", None)):
            return None
        value = macros.get_row(
            "asset_replicas",
            resource_id,
            id_column="asset_replica_id",
        )
        return None if value is None else dict(value)
    raise CoreDispatchError(f"Unknown acquisition kind `{kind}`.")


def _placed_image(runtime: CoreRuntime, image: dict[str, Any]) -> dict[str, Any]:
    """
    Point an image at a file which can be read now, if its own has moved.

    An image keeps the Store and key it was saved under. Its bytes are a Digital Asset,
    which may since have been moved to another Store or lost its first copy.

    Example:
        >>> _placed_image(runtime, {"image_id": 3, "image_hash_sha256": None})  # doctest: +SKIP
        {'image_id': 3, 'image_hash_sha256': None}


    :param runtime: Runtime with the catalogue's Replicas.
    :param image: The image's row.
    :return: The row, with another Store and key when a readable copy is only there.
    """
    macros: Any = getattr(runtime.database, "macros", None)
    sha256 = image.get("image_hash_sha256")
    if not sha256 or not callable(getattr(macros, "get_rows", None)):
        return image
    places = [
        (replica["asset_replica_store_id"], replica["asset_replica_storage_key"])
        for asset in macros.get_rows(
            "digital_assets", where={"digital_asset_hash_sha256": sha256}
        )
        for replica in macros.get_rows(
            "asset_replicas",
            where={"asset_replica_digital_asset_id": asset["digital_asset_id"]},
            order_by=("asset_replica_id",),
        )
        if replica["asset_replica_presence_status"] in READABLE_REPLICA_STATES
    ]
    if not places or (image["image_store_id"], image["image_storage_key"]) in places:
        return image
    return {
        **image,
        "image_store_id": places[0][0],
        "image_storage_key": places[0][1],
    }


def _resource_prefix(kind: str) -> str:
    """Name the column prefix which describes one resource kind's location."""
    return {"legacy-file": "file", "image": "image"}.get(kind, "asset_replica")


def _resource_store(
    runtime: CoreRuntime, *, kind: str, row: Mapping[str, Any]
) -> dict[str, Any] | None:
    """Resolve a resource's Store row while the shared catalogue is still held."""
    return _store_row(runtime, row.get(_resource_prefix(kind) + "_store_id"))


def _shares_reads(
    runtime: CoreRuntime,
    *,
    kind: str,
    row: Mapping[str, Any],
    store: Mapping[str, Any] | None,
) -> bool:
    """Decide whether reading this resource may overlap other Core work.

    A resource without a Store is a plain local file, which each read opens itself.
    """
    if store is None:
        return True
    try:
        configuration = store_configuration_from_row(
            store, fallback_store_id=int(row[_resource_prefix(kind) + "_store_id"])
        )
    except KeyError, TypeError, ValueError:
        return False  # The read reports this resource's own error.
    return shares_reads(runtime.services.library.storage, configuration.store_uuid)


def _resource_bytes(
    runtime: CoreRuntime,
    *,
    kind: str,
    row: Mapping[str, Any],
    store: Mapping[str, Any] | None,
) -> bytes:
    """Read a small resource; larger transfers require the versioned range API."""
    from LiuXin_alpha.core.acquisition_ranges import read_range

    result = read_range(runtime, kind=kind, row=row, store=store)
    if not result["complete"]:
        raise CoreDispatchError(
            "Use acquisition.read-range for resources larger than one MiB",
            code="acquisition_range_required",
        )
    return result["content"]


def acquisition_formats(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List a Work's legacy files and managed Replicas, adding a current resolution hint for each resource.

    Missing Works return an empty list. Each resource is looked up separately;
    vanished resources keep their listing with resolution=None. Listings are
    not filtered to readable/healthy resources and no bytes are fetched here.
    Invalid listing IDs or resolution failures can abort the entire request.

    Example:
        >>> result = acquisition_formats(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime supplying Work/file relationships, managed resource rows, and Store/path resolution.
    :param query: Query with required integer work_id.
    :return: work_id and ordered format dictionaries augmented in place with resolution hints or None.
    """
    work_id = _required_int(_payload(query), "work_id")
    row = get_row(runtime, "works", work_id)
    if row is None:
        return {"work_id": work_id, "formats": []}
    records = work_files(runtime, row)
    for record in records:
        resource = _resource_row(
            runtime,
            kind=str(record["kind"]),
            resource_id=int(record["id"]),
        )
        record["resolution"] = (
            None
            if resource is None
            else _resolution(
                runtime,
                kind=str(record["kind"]),
                row=resource,
            )
        )
    return {"work_id": work_id, "formats": records}


def acquisition_resolve(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    Normalize kind/ID, require the resource row, and return its redirect/Core/unavailable delivery hint.

    Resolution trusts stored location metadata and does not fetch redirect
    URLs or verify backend bytes. A Core-readable hint can still fail on read.

    Example:
        >>> result = acquisition_resolve(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing resource-row lookup and Store/local-path resolution.
    :param query: Query with kind (legacy-file/image/replica, stripped/lowercased) and required integer id.
    :return: Resource identity/name and delivery/readable fields, plus location or Store/key details when applicable.
    :raises CoreDispatchError: For unknown kinds or acquisition_not_found when the row/lookup capability is absent.
    """
    payload = _payload(query)
    kind = str(payload.get("kind") or "").strip().lower()
    resource_id = _required_int(payload, "id")
    row = _resource_row(runtime, kind=kind, resource_id=resource_id)
    if row is None:
        raise CoreDispatchError(
            f"Unknown {kind} {resource_id}.",
            code="acquisition_not_found",
        )
    return _resolution(runtime, kind=kind, row=row)


def acquisition_read(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> object:
    """
    Resolve one resource and, when marked readable, load its entire content for outer Core wire encoding.

    Any readable=False result raises acquisition_redirect, including unavailable
    resources with no redirect URL. Stored HTTP sources take precedence over
    local paths, so they can block a local read even when such bytes exist.
    Resolution and reading are separate observations without a shared snapshot.

    Example:
        >>> result = acquisition_read(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing resource resolution and whole-byte acquisition reads.
    :param query: Query with normalized supported kind and required integer id.
    :return: Resource resolution plus raw bytes content, or that read left for dispatch to finish outside the command lock.
    :raises CoreDispatchError: For missing/unknown resources, unreadable resolution, or exhausted acquisition read paths.
    """
    payload = _payload(query)
    kind = str(payload.get("kind") or "").strip().lower()
    resource_id = _required_int(payload, "id")
    row = _resource_row(runtime, kind=kind, resource_id=resource_id)
    if row is None:
        raise CoreDispatchError(
            f"Unknown {kind} {resource_id}.",
            code="acquisition_not_found",
        )
    resolved = _resolution(runtime, kind=kind, row=row)
    if not resolved["readable"]:
        raise CoreDispatchError(
            "The acquisition resource must be followed as a redirect.",
            code="acquisition_redirect",
            details=resolved,
        )
    store = _resource_store(runtime, kind=kind, row=row)
    return store_reader(
        runtime,
        lambda: {
            "resource": resolved,
            "content": _resource_bytes(runtime, kind=kind, row=row, store=store),
        },
        shared=_shares_reads(runtime, kind=kind, row=row, store=store),
    )


def acquisition_read_range(runtime: CoreRuntime, query: CoreQuery) -> object:
    """
    Read one bounded byte range of a resolved acquisition resource.

    The caller sends the returned version back as ``if_version`` with later
    chunks, so a resource that changes mid-download is reported rather than
    stitched together. When every content-reader slot is taken, Core refuses
    the read instead of queueing it.

    Example:
        >>> chunk = acquisition_read_range(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime resolving the resource and holding the content-reader slots.
    :param query: Query with kind and id, and optional offset, length (default 1 MiB) and if_version.
    :return: The resolved resource plus the chunk receipt from ``acquisition_ranges.read_range``.
    :raises CoreDispatchError: If the resource is unknown, needs a redirect, or every reader is busy.
    """
    from LiuXin_alpha.core.acquisition_ranges import read_range

    payload = _payload(query)
    kind = str(payload.get("kind") or "").strip().lower()
    row = _resource_row(runtime, kind=kind, resource_id=_required_int(payload, "id"))
    if row is None:
        raise CoreDispatchError(
            "Unknown acquisition resource", code="acquisition_not_found"
        )
    resolved = _resolution(runtime, kind=kind, row=row)
    if not resolved["readable"]:
        raise CoreDispatchError(
            "Resource requires redirect",
            code="acquisition_redirect",
            details=resolved,
        )
    store = _resource_store(runtime, kind=kind, row=row)
    return store_reader(
        runtime,
        lambda: {
            "resource": resolved,
            **read_range(
                runtime,
                kind=kind,
                row=row,
                store=store,
                offset=payload.get("offset", 0),
                length=payload.get("length", 1024 * 1024),
                if_version=payload.get("if_version"),
            ),
        },
        shared=_shares_reads(runtime, kind=kind, row=row, store=store),
    )


def acquisition_cover(
    runtime: CoreRuntime,
    query: CoreQuery,
) -> dict[str, Any]:
    """
    List directly related image rows as cover candidates with MIME and acquisition-resolution hints.

    Missing Works and absent relationships yield empty lists. Images without
    IDs are skipped; others remain in relationship order without deduplication,
    ranking, resizing, or a readability filter. No image content is read here.

    Example:
        >>> result = acquisition_cover(runtime, query)  # doctest: +SKIP


    :param runtime: Runtime providing Work/image relationships and stored-location resolution.
    :param query: Query with required integer work_id.
    :return: work_id and cover candidate dictionaries containing image ID, display name, MIME, and resolution.
    """
    work_id = _required_int(_payload(query), "work_id")
    work = get_row(runtime, "works", work_id)
    if work is None:
        return {"work_id": work_id, "covers": []}
    covers = []
    for image in related_rows(runtime, work, "images", source_table="works"):
        image_id = image.get("image_id")
        if image_id is None:
            continue
        image = _placed_image(runtime, image)
        covers.append(
            {
                "kind": "image",
                "id": image_id,
                "name": primary_text("images", image),
                "mime_type": (
                    image.get("image_mime_type")
                    or mimetypes.guess_type(str(image.get("image_name") or ""))[0]
                    or "application/octet-stream"
                ),
                "resolution": _resolution(
                    runtime,
                    kind="image",
                    row=image,
                ),
            }
        )
    return {"work_id": work_id, "covers": covers}
