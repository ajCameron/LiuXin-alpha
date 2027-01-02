"""
Present a native Store's files to metadata ingest, and attach them to Items.

A disk scan records each file as a hashed Digital Asset with a Replica location
in its Store. Ingest works per file, so each Asset with a readable Replica in
the Store is one file: its ID is the Asset ID and its storage key is the
Replica's key. An Item holds a file through ``digital_asset_item_links``, which
the StorageManager writes inside the caller's transaction.
"""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import PurePosixPath
from typing import Any
from uuid import UUID

from LiuXin_alpha.databases.column_reads import columns_holding
from LiuXin_alpha.storage.api.storage_manager_api import READABLE_REPLICA_STATES

# Asset ID, key, size in bytes and linked Item.
StoreFile = tuple[int, str, int, int | None]

PRIMARY_ROLE = "primary_payload"
_LINKS = "digital_asset_item_links"
_LINK_ASSET = "digital_asset_item_link_digital_asset_id"
_LINK_ITEM = "digital_asset_item_link_item_id"


def page_of_files(
    database: Any, storage: Any, store_ref: UUID, *, after: int = 0, limit: int = 1000
) -> tuple[list[StoreFile], int | None]:
    """
    List some of a Store's readable files, in one short read.

    Example:
        >>> page_of_files(db, library.storage, store_uuid)  # doctest: +SKIP
        ([(3, 'shelf/frankenstein.epub', 4096, None)], None)


    :param database: Open catalogue database with the portable SQL macros.
    :param storage: StorageManager owning the Store's Replicas and Assets.
    :param store_ref: The Store's UUID.
    :param after: What the last call returned, or 0 to start.
    :param limit: Most Replicas to look at.
    :return: Asset ID, key, size and linked Item of each file, and where to go on, or
        None at the end. An Asset comes once for each of its Replicas.
    """
    found, last = storage.page_store_files(store_ref, after=after, limit=limit)
    linked = linked_items(database, sorted({asset_id for asset_id, _, _ in found}))
    return [
        (
            asset_id,
            key,
            int(
                storage.get_digital_asset_record(asset_id).size_bytes
                if size is None
                else size
            ),
            linked.get(asset_id),
        )
        for asset_id, key, size in found
    ], last


def file_rows(files: Iterable[StoreFile]) -> list[dict[str, Any]]:
    """
    Turn a Store's files into ingest rows, one per Asset.

    An Asset with several Replicas in the Store is listed once, at its first key
    in sort order.

    Example:
        >>> [row["file_storage_key"] for row in file_rows([(3, "b.epub", 9, None), (3, "a.epub", 9, None)])]
        ['a.epub']


    :param files: Every file, from ``page_of_files``.
    :return: Rows with ``file_id`` (the Asset ID), ``file_storage_key``,
        ``file_extension``, ``file_item_id`` (a linked Item, or None) and
        ``file_size_bytes``.
    """
    chosen: dict[int, StoreFile] = {}
    for file in files:
        if file[0] not in chosen or file[1] < chosen[file[0]][1]:
            chosen[file[0]] = file
    return [
        {
            "file_id": asset_id,
            "file_storage_key": key,
            "file_extension": PurePosixPath(key).suffix.lower().lstrip("."),
            "file_item_id": item_id,
            "file_size_bytes": size,
        }
        for asset_id, key, size, item_id in chosen.values()
    ]


def linked_items(database: Any, asset_ids: Sequence[int]) -> dict[int, int]:
    """
    Map each of these Assets which is linked to an Item to that Item, whatever the link's role.

    Example:
        >>> linked_items(db, [3, 4])  # doctest: +SKIP
        {3: 12}


    :param database: Open catalogue database with the portable SQL macros.
    :param asset_ids: Different Asset IDs.
    :return: Asset ID to Item ID; with several links, the lowest Item ID.
    """
    linked: dict[int, int] = {}
    for asset, item in columns_holding(
        database.macros, _LINKS, (_LINK_ASSET, _LINK_ITEM), asset_ids
    ):
        asset_id, item_id = int(asset), int(item)
        linked[asset_id] = min(item_id, linked.get(asset_id, item_id))
    return linked


def linked_item(database: Any, asset_id: int) -> int | None:
    """
    Find the Item an Asset is linked to, if any.

    Example:
        >>> linked_item(db, 3)  # doctest: +SKIP
        12


    :param database: Open catalogue database supporting ``search``.
    :param asset_id: Asset ID.
    :return: The lowest linked Item ID, or None.
    """
    items = [
        int(row[_LINK_ITEM]) for row in database.search(_LINKS, _LINK_ASSET, asset_id)
    ]
    return min(items) if items else None


def replica_keys(
    storage: Any, asset_id: int, store_ref: UUID | None = None
) -> set[str]:
    """
    Collect the keys of an Asset's readable Replicas, optionally in one Store.

    Example:
        >>> replica_keys(library.storage, 3, store_uuid)  # doctest: +SKIP
        {'shelf/frankenstein.epub'}


    :param storage: StorageManager owning the Replicas.
    :param asset_id: Asset ID.
    :param store_ref: Optional Store UUID to restrict to.
    :return: Storage keys.
    """
    return {
        str(replica.location.key)
        for replica in storage.iter_replica_records(
            digital_asset_id=asset_id, store_ref=store_ref
        )
        if _readable(replica)
    }


def attach(storage: Any, item_id: int, asset_id: int) -> None:
    """
    Link an Item to the Asset holding its file, as its primary payload.

    Example:
        >>> attach(library.storage, 12, 3)  # doctest: +SKIP


    :param storage: StorageManager; the link joins the caller's open transaction.
    :param item_id: Item created for the file.
    :param asset_id: The file's Asset.
    :return: None.
    """
    storage.link_item_to_digital_asset(item_id, asset_id, role=PRIMARY_ROLE)


def _readable(replica: Any) -> bool:
    """
    Tell whether a Replica's recorded state lets its bytes be read.

    Example:
        >>> from types import SimpleNamespace as N
        >>> _readable(N(observation=N(state=N(value="present"))))
        True


    :param replica: Replica record.
    :return: True for present, unverified and verified Replicas.
    """
    state = getattr(getattr(replica, "observation", None), "state", None)
    return str(getattr(state, "value", state)) in READABLE_REPLICA_STATES
