"""
Present a native Store's files to metadata ingest, and attach them to Items.

A disk scan records each file as a hashed Digital Asset with a Replica location
in its Store. Ingest works per file, so each Asset with a readable Replica in
the Store is one file: its ID is the Asset ID and its storage key is the
Replica's key. An Item holds a file through ``digital_asset_item_links``, which
the StorageManager writes inside the caller's transaction.
"""

from __future__ import annotations

from pathlib import PurePosixPath
from typing import Any
from uuid import UUID

from LiuXin_alpha.databases.column_reads import read_columns
from LiuXin_alpha.storage.api.storage_manager_api import READABLE_REPLICA_STATES

PRIMARY_ROLE = "primary_payload"
_LINKS = "digital_asset_item_links"
_LINK_ASSET = "digital_asset_item_link_digital_asset_id"
_LINK_ITEM = "digital_asset_item_link_item_id"


def store_file_rows(
    database: Any, storage: Any, store_ref: UUID
) -> list[dict[str, Any]]:
    """
    List a Store's files as ingest rows, one per Asset with a readable Replica there.

    An Asset with several Replicas in the Store is listed once, at its first key
    in sort order.

    Example:
        >>> rows = store_file_rows(db, library.storage, store_uuid)  # doctest: +SKIP
        >>> sorted(rows[0])  # doctest: +SKIP
        ['file_extension', 'file_id', 'file_item_id', 'file_size_bytes', 'file_storage_key']


    :param database: Open catalogue database with the portable SQL macros.
    :param storage: StorageManager owning the Store's Replicas and Assets.
    :param store_ref: The Store's UUID.
    :return: Rows with ``file_id`` (the Asset ID), ``file_storage_key``,
        ``file_extension``, ``file_item_id`` (a linked Item, or None) and
        ``file_size_bytes``.
    """
    linked = linked_items(database)
    keys: dict[int, str] = {}
    sizes: dict[int, int | None] = {}
    for asset_id, key, size in storage.iter_store_files(store_ref):
        if asset_id not in keys or key < keys[asset_id]:
            keys[asset_id] = key
            sizes[asset_id] = size
    rows = []
    for asset_id, key in keys.items():
        size = sizes[asset_id]
        if size is None:
            size = storage.get_digital_asset_record(asset_id).size_bytes
        rows.append(
            {
                "file_id": asset_id,
                "file_storage_key": key,
                "file_extension": PurePosixPath(key).suffix.lower().lstrip("."),
                "file_item_id": linked.get(asset_id),
                "file_size_bytes": int(size),
            }
        )
    return rows


def linked_items(database: Any) -> dict[int, int]:
    """
    Map each Asset linked to an Item to that Item, whatever the link's role.

    Example:
        >>> linked_items(db)  # doctest: +SKIP
        {3: 12}


    :param database: Open catalogue database with the portable SQL macros.
    :return: Asset ID to Item ID; with several links, the lowest Item ID.
    """
    linked: dict[int, int] = {}
    for asset, item in read_columns(database.macros, _LINKS, (_LINK_ASSET, _LINK_ITEM)):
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
