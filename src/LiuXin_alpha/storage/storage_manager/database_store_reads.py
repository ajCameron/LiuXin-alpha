"""
Read what one Store holds, without reading the rest of the library.

Copy records are indexed by Store. A question about one Store used to decode every
copy in the library, which took nine seconds for each plan at 100,000 books. Listing
its files needs no records at all: their columns hold the key, state and size.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.databases.column_reads import read_columns
from LiuXin_alpha.storage.api import models as storage_models
from LiuXin_alpha.storage.api import storage_manager_api as manager_api

if TYPE_CHECKING:
    from LiuXin_alpha.storage.storage_manager.database_repository import (
        DatabaseStorageMetadataRepository,
    )

StoreFile = tuple[
    manager_api.ReplicaID, manager_api.DigitalAssetID, str | None, int | None
]


class StoreReads:
    """
    Read one Store's copies through the repository's current macros.

    Example:
        >>> reads = StoreReads(repository)  # doctest: +SKIP
        >>> reads.files(store_uuid)  # doctest: +SKIP
        [(12, 3, 'shelf/frankenstein.epub', 4096)]
    """

    def __init__(self, repository: DatabaseStorageMetadataRepository) -> None:
        """
        Keep the repository whose rows are read.

        Example:
            >>> reads = StoreReads(repository)  # doctest: +SKIP


        :param repository: Repository owning the Replica rows and their decoder.
        :return: None.
        """
        self._repository = repository

    def records(
        self, store_ref: storage_models.StoreUUID
    ) -> Mapping[manager_api.ReplicaID, manager_api.ReplicaRecord]:
        """
        Decode the Replicas in one Store.

        Example:
            >>> records = reads.records(store_uuid)  # doctest: +SKIP


        :param store_ref: The Store's UUID.
        :return: Records by Replica ID; none if the Store isn't in the catalogue.
        """
        rows: list[Mapping[str, Any]] = []
        for store_id in self._repository.lookups.store_ids(store_ref):
            rows += self._repository.macros.get_rows(
                "asset_replicas",
                where={"asset_replica_store_id": store_id},
                order_by=("asset_replica_id",),
            )
        return self._repository._load_replicas(rows)

    def files(self, store_ref: storage_models.StoreUUID) -> list[StoreFile]:
        """
        List the readable Replicas in one Store, decoding no records.

        A key which the database can't hold exactly is stored escaped, so any key which
        might be is given as None: the record has the real one.

        Example:
            >>> reads.files(store_uuid)  # doctest: +SKIP
            [(12, 3, 'shelf/frankenstein.epub', 4096)]


        :param store_ref: The Store's UUID.
        :return: Replica ID, Asset ID, key and the Asset's size, in Replica order.
        """
        found: list[StoreFile] = []
        for store_id in self._repository.lookups.store_ids(store_ref):
            for replica_id, asset_id, key, state, size in read_columns(
                self._repository.macros,
                "asset_replicas",
                (
                    "asset_replica_id",
                    "asset_replica_digital_asset_id",
                    "asset_replica_storage_key",
                    "asset_replica_presence_status",
                ),
                where={"asset_replica_store_id": store_id},
                joined=(
                    "digital_assets",
                    "asset_replica_digital_asset_id",
                    ("digital_asset_size_bytes",),
                ),
            ):
                if asset_id is None or key is None:
                    continue
                if (state or "unverified") not in manager_api.READABLE_REPLICA_STATES:
                    continue
                found.append(
                    (
                        cast(manager_api.ReplicaID, int(replica_id)),
                        cast(manager_api.DigitalAssetID, int(asset_id)),
                        None if "\\" in key else str(key),
                        None if size is None else int(size),
                    )
                )
        return found


__all__ = ["StoreFile", "StoreReads"]
