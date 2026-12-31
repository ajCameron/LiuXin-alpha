"""
List the legacy files and managed Replicas that belong to a Work.

A Work's files are found through its Items: legacy file links and managed
Asset/Replica records are both reported, for the browse and acquisition
handlers.
"""

# pyright: reportImportCycles=false

from __future__ import annotations

import mimetypes
from collections.abc import Iterable, Mapping
from pathlib import Path
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.program_services.browse_rows import (
    related_rows,
    search_rows,
    table_id_column,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime


def work_item_ids(
    runtime: CoreRuntime,
    work: Mapping[str, Any],
) -> list[int]:
    """
    Collect Items reached through Work/Expression/Manifestation links and direct Work/Item links.

    Manifestation IDs drive an item_manifestation_id search. Missing identities
    are skipped; non-None Item IDs are int-converted, deduplicated, and sorted.
    Relation/search fallbacks can omit links, and conversion errors propagate.

    Example:
        >>> item_ids = work_item_ids(runtime, work_row)  # doctest: +SKIP


    :param runtime: Runtime providing relation reads, Item search, and ID-column lookup.
    :param work: Source Work mapping used for both indirect and direct relationship traversal.
    :return: Sorted unique integer Item IDs across the observed relationship paths.
    """
    item_ids: set[int] = set()
    for expression in related_rows(runtime, work, "expressions", source_table="works"):
        manifestations = related_rows(
            runtime, expression, "manifestations", source_table="expressions"
        )
        for manifestation in manifestations:
            manifestation_id = manifestation.get(
                table_id_column(runtime, "manifestations")
            )
            if manifestation_id is None:
                continue
            for item in search_rows(
                runtime,
                "items",
                "item_manifestation_id",
                manifestation_id,
            ):
                item_id = item.get(table_id_column(runtime, "items"))
                if item_id is not None:
                    item_ids.add(int(item_id))
    for item in related_rows(runtime, work, "items", source_table="works"):
        item_id = item.get(table_id_column(runtime, "items"))
        if item_id is not None:
            item_ids.add(int(item_id))
    return sorted(item_ids)


def legacy_file_record(row: Mapping[str, Any]) -> dict[str, Any]:
    """
    Project a legacy files row into an acquisition listing without checking its location or availability.

    Name prefers file_name, original name, storage key, then download.bin. Extension
    prefers stored values, then filename suffix, and is lowercased but not stripped.
    MIME falls back through name inference to octet-stream. A zero size_bytes is
    falsey and therefore falls back to file_size rather than necessarily remaining zero.

    Example:
        >>> record = legacy_file_record({"file_id": 7, "file_name": "BOOK.EPUB", "file_size_bytes": 4})
        >>> record["kind"], record["extension"], record["size"]
        ('legacy-file', 'epub', 4)


    :param row: Legacy file mapping containing optional identity, naming, MIME, size, and Store fields.
    :return: New listing dictionary with kind, IDs, name/extension/MIME, size, and Store/key hints.
    """
    name = str(
        row.get("file_name")
        or row.get("file_original_name")
        or row.get("file_storage_key")
        or "download.bin"
    )
    extension = str(
        row.get("file_extension")
        or row.get("file_original_extension")
        or Path(name).suffix.lstrip(".")
        or ""
    ).lower()
    return {
        "kind": "legacy-file",
        "id": row.get("file_id"),
        "item_id": row.get("file_item_id"),
        "name": name,
        "extension": extension,
        "mime_type": (
            row.get("file_mime_type")
            or mimetypes.guess_type(name)[0]
            or "application/octet-stream"
        ),
        "size": row.get("file_size_bytes") or row.get("file_size"),
        "store_id": row.get("file_store_id"),
        "storage_key": row.get("file_storage_key"),
    }


def _add_asset_replicas(
    macros: Any,
    results: list[dict[str, Any]],
    seen_replicas: set[int],
    asset_id: Any,
    *,
    item_id: int,
    composite_id: Any = None,
    member_sequence: Any = None,
) -> None:
    """
    Append previously unseen Replicas for one linked Asset, using the first observed relationship context.

    None or absent Assets add nothing. Replica IDs are marked seen before
    listing fields are built. Name/extension/MIME use stored values and filename
    fallbacks; zero observed size falls back to Asset size. Exceptions propagate
    and can leave results partially populated.

    Example:
        >>> _add_asset_replicas(macros, [], set(), 7, item_id=3, composite_id=2, member_sequence=0)  # doctest: +SKIP


    :param macros: Portable macro owner providing get_row and get_rows.
    :param results: Replica listings collected so far, extended in place.
    :param seen_replicas: Replica IDs already listed, extended in place.
    :param asset_id: Asset lookup identity; None skips the operation.
    :param item_id: Originating Item identity attached to every newly appended Replica listing.
    :param composite_id: Optional Composite Digital Asset context, omitted for direct Item links.
    :param member_sequence: Optional stored member sequence copied to the listing, not used to sort it.
    :return: None after extending results and seen_replicas.
    """
    if asset_id is None:
        return
    asset = macros.get_row(
        "digital_assets",
        asset_id,
        id_column="digital_asset_id",
    )
    if asset is None:
        return
    replicas = macros.get_rows(
        "asset_replicas",
        where={"asset_replica_digital_asset_id": asset_id},
        order_by=("asset_replica_id",),
    )
    for replica in replicas:
        replica_id = int(replica["asset_replica_id"])
        if replica_id in seen_replicas:
            continue
        seen_replicas.add(replica_id)
        name = str(
            replica.get("asset_replica_name")
            or asset.get("digital_asset_name")
            or replica.get("asset_replica_storage_key")
            or "asset.bin"
        )
        extension = str(
            replica.get("asset_replica_extension")
            or asset.get("digital_asset_extension")
            or Path(name).suffix.lstrip(".")
            or ""
        ).lower()
        results.append(
            {
                "kind": "replica",
                "id": replica_id,
                "asset_id": asset_id,
                "composite_id": composite_id,
                "member_sequence": member_sequence,
                "item_id": item_id,
                "name": name,
                "extension": extension,
                "mime_type": (
                    asset.get("digital_asset_mime_type")
                    or mimetypes.guess_type(name)[0]
                    or "application/octet-stream"
                ),
                "size": (
                    replica.get("asset_replica_observed_size_bytes")
                    or asset.get("digital_asset_size_bytes")
                ),
                "store_id": replica.get("asset_replica_store_id"),
                "storage_key": replica.get("asset_replica_storage_key"),
                "mode": replica.get("asset_replica_mode"),
            }
        )


def _asset_records(
    runtime: CoreRuntime,
    item_ids: Iterable[int],
) -> list[dict[str, Any]]:
    """
    List all Replica rows linked to Items directly or through Composite Digital Asset members.

    Items follow input order; direct links precede composite members per Item,
    and macro queries request link/Replica ID order, not member sequence order.
    Replica IDs are deduplicated globally, retaining the first Item/composite context.
    No health, mode, or availability filter is applied. Only get_rows capability is
    checked initially; later missing get_row support or query failures can raise.

    Example:
        >>> records = _asset_records(runtime, [7])  # doctest: +SKIP


    :param runtime: Runtime whose database macros can read Asset, Replica, Item-link, and composite-member rows.
    :param item_ids: Item identities consumed in supplied order without independent normalization or deduplication.
    :return: Replica listing dictionaries, or empty when portable get_rows capability is unavailable.
    """
    macros = getattr(runtime.database, "macros", None)
    if macros is None or not callable(getattr(macros, "get_rows", None)):
        return []
    results: list[dict[str, Any]] = []
    seen_replicas: set[int] = set()

    for item_id in item_ids:
        links = macros.get_rows(
            "digital_asset_item_links",
            where={"digital_asset_item_link_item_id": item_id},
            order_by=("digital_asset_item_link_id",),
        )
        for link in links:
            _add_asset_replicas(
                macros,
                results,
                seen_replicas,
                link.get("digital_asset_item_link_digital_asset_id"),
                item_id=item_id,
            )
        composite_links = macros.get_rows(
            "composite_digital_asset_item_links",
            where={
                "composite_digital_asset_item_link_item_id": item_id,
            },
            order_by=("composite_digital_asset_item_link_id",),
        )
        for composite_link in composite_links:
            composite_id = composite_link.get(
                "composite_digital_asset_item_link_composite_digital_asset_id"
            )
            if composite_id is None:
                continue
            members = macros.get_rows(
                "composite_digital_asset_digital_asset_links",
                where={
                    "composite_digital_asset_digital_asset_link_composite_digital_asset_id": composite_id,
                },
                order_by=("composite_digital_asset_digital_asset_link_id",),
            )
            for member in members:
                _add_asset_replicas(
                    macros,
                    results,
                    seen_replicas,
                    member.get(
                        "composite_digital_asset_digital_asset_link_digital_asset_id"
                    ),
                    item_id=item_id,
                    composite_id=composite_id,
                    member_sequence=member.get(
                        "composite_digital_asset_digital_asset_link_sequence_number"
                    ),
                )
    return results


def work_files(
    runtime: CoreRuntime,
    work: Mapping[str, Any],
) -> list[dict[str, Any]]:
    """
    Combine direct/Item-linked legacy files with Item-linked managed Replica listings for a Work.

    Direct legacy rows are appended without deduplicating each other. Their IDs
    suppress later Item-linked duplicates; rows without IDs remain undeduplicated.
    Managed listings follow all legacy listings and have separate Replica-ID
    deduplication. No resource resolution or byte read occurs here.

    Example:
        >>> formats = work_files(runtime, work_row)  # doctest: +SKIP


    :param runtime: Runtime providing Work-to-Item relationships, file search, and managed-asset macros.
    :param work: Work mapping whose direct files and associated Items are inspected.
    :return: Legacy-file listings followed by managed-Replica listings, without a global format sort.
    """
    item_ids = work_item_ids(runtime, work)
    legacy: list[dict[str, Any]] = []
    # A library on PostgreSQL never had this table. Its files are all managed ones.
    if "files" not in runtime.services.database.get_tables():
        return _asset_records(runtime, item_ids)
    seen: set[int] = set()
    for row in related_rows(runtime, work, "files", source_table="works"):
        file_id = row.get("file_id")
        if file_id is not None:
            seen.add(int(file_id))
        legacy.append(legacy_file_record(row))
    for item_id in item_ids:
        for row in search_rows(runtime, "files", "file_item_id", item_id):
            file_id = row.get("file_id")
            if file_id is not None and int(file_id) in seen:
                continue
            if file_id is not None:
                seen.add(int(file_id))
            legacy.append(legacy_file_record(row))
    return legacy + _asset_records(runtime, item_ids)
