"""
Read what one Store holds, without reading the rest of the library.

Copy records are indexed by Store. A question about one Store used to decode every
copy in the library, which took nine seconds for each plan at 100,000 books. Listing
its files needs no records at all: their columns hold the key, state and size.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.databases.column_reads import ids_page, read_columns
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
        return self._readable(self._file_rows(store_ref))

    def files_page(
        self, store_ref: storage_models.StoreUUID, after: int, limit: int
    ) -> tuple[list[StoreFile], int | None]:
        """
        List the readable ones among the next Replicas in one Store.

        Example:
            >>> reads.files_page(store_uuid, 0, 100)  # doctest: +SKIP
            ([(12, 3, 'shelf/frankenstein.epub', 4096)], None)


        :param store_ref: The Store's UUID.
        :param after: The last Replica already looked at, or 0 to start.
        :param limit: Most Replicas to look at.
        :return: The files as in ``files``, and the last Replica looked at, or None if
            there are no more.
        """
        rows = self._file_rows(store_ref, after=after, limit=limit)[:limit]
        last = int(rows[-1][0]) if len(rows) == limit else None
        return self._readable(rows), last

    def claims(self, store_ref: storage_models.StoreUUID) -> list[manager_api.StoreClaim]:
        """
        List every Replica in one Store which isn't deleted, decoding no records.

        Example:
            >>> reads.claims(store_uuid)  # doctest: +SKIP
            [StoreClaim(replica_id=12, digital_asset_id=3, mode=<ReplicaMode.ACTIVE: 'active'>)]


        :param store_ref: The Store's UUID.
        :return: The claims, in Replica order.
        """
        found = [
            manager_api.StoreClaim(
                cast(manager_api.ReplicaID, int(replica_id)),
                cast(manager_api.DigitalAssetID, int(asset_id)),
                manager_api.ReplicaMode(mode or "active"),
            )
            for store_id in self._repository.lookups.store_ids(store_ref)
            for replica_id, asset_id, mode, state in read_columns(
                self._repository.macros,
                "asset_replicas",
                (
                    "asset_replica_id",
                    "asset_replica_digital_asset_id",
                    "asset_replica_mode",
                    "asset_replica_presence_status",
                ),
                where={"asset_replica_store_id": store_id},
            )
            if asset_id is not None and state != "deleted"
        ]
        return sorted(found, key=lambda claim: int(claim.replica_id))

    def replica_ids(
        self, states: Collection[manager_api.ReplicaState], offset: int, limit: int | None
    ) -> tuple[list[manager_api.ReplicaID], int]:
        """
        List some Replicas in any of these states, and count them all.

        Example:
            >>> reads.replica_ids({manager_api.ReplicaState.MISSING}, 0, 10)  # doctest: +SKIP
            ([12], 1)


        :param states: The states to look for.
        :param offset: How many to leave out at the start.
        :param limit: Most to list; None for all.
        :return: The lowest IDs first, and how many there are in all.
        """
        found, total = ids_page(
            self._repository.macros,
            "asset_replicas",
            among=(
                "asset_replica_presence_status",
                "unverified",
                sorted(state.value for state in states),
            ),
            offset=offset,
            limit=limit,
        )
        return [cast(manager_api.ReplicaID, number) for number in found], total

    def asset_ids(
        self, limit: int | None
    ) -> tuple[list[manager_api.DigitalAssetID], int]:
        """
        List the first Assets, and count them all.

        Example:
            >>> reads.asset_ids(2)  # doctest: +SKIP
            ([1, 2], 40)


        :param limit: Most to list; None for all.
        :return: The lowest IDs first, and how many there are in all.
        """
        found, total = ids_page(
            self._repository.macros, "digital_assets", limit=limit
        )
        return [cast(manager_api.DigitalAssetID, number) for number in found], total

    def _file_rows(
        self, store_ref: storage_models.StoreUUID, **page: int
    ) -> list[tuple[Any, ...]]:
        """
        Read the columns which describe a Store's files, in Replica order.

        Example:
            >>> reads._file_rows(store_uuid, after=0, limit=1)  # doctest: +SKIP
            [(12, 3, 'shelf/frankenstein.epub', 'present', 4096)]


        :param store_ref: The Store's UUID.
        :param page: Optional ``after`` and ``limit``, for each of the Store's rows.
        :return: Replica ID, Asset ID, key, state and the Asset's size.
        """
        rows: list[tuple[Any, ...]] = []
        for store_id in self._repository.lookups.store_ids(store_ref):
            rows += read_columns(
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
                **page,
            )
        return sorted(rows, key=lambda row: int(row[0]))

    def _readable(self, rows: list[tuple[Any, ...]]) -> list[StoreFile]:
        """
        Keep the files whose recorded state lets them be read.

        Example:
            >>> reads._readable([(12, 3, "a.epub", "missing", 5)])  # doctest: +SKIP
            []


        :param rows: Rows from ``_file_rows``.
        :return: Replica ID, Asset ID, key and the Asset's size.
        """
        return [
            (
                cast(manager_api.ReplicaID, int(replica_id)),
                cast(manager_api.DigitalAssetID, int(asset_id)),
                None if "\\" in key else str(key),
                None if size is None else int(size),
            )
            for replica_id, asset_id, key, state, size in rows
            if asset_id is not None
            and key is not None
            and (state or "unverified") in manager_api.READABLE_REPLICA_STATES
        ]


__all__ = ["StoreFile", "StoreReads"]
