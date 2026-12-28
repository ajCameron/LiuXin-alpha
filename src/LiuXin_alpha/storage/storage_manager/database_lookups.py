"""
Indexed row lookups that keep storage searches independent of catalogue size.

Finding an existing Asset by digest, or the live Replica at a location, used to
read every Asset or Replica record, once or twice per ingested file. The
repository mirrors each Asset's SHA-256 and BLAKE3 values and each Replica's
Store and key into indexed columns, so these lookups name the few candidates
directly. Callers still apply their full matching rule to each candidate, and
fall back to a full scan when a lookup can't narrow the search.
"""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import Any, cast

from LiuXin_alpha.storage.api import models as storage_models
from LiuXin_alpha.storage.api import storage_manager_api as manager_api
from LiuXin_alpha.storage.storage_manager.database_mappings import (
    RepositoryRecordMapping,
)

# Digest algorithms the repository's upsert_asset mirrors into columns.
MIRRORED_DIGEST_COLUMNS = {
    "sha256": "digital_asset_hash_sha256",
    "blake3": "digital_asset_hash_blake3",
}


class StorageRowLookups:
    """
    Read candidate Asset and Replica IDs through the repository's current macros.

    Reads go straight to the database, through any open transaction, never
    through a shared cache.

    Example:
        >>> lookups = StorageRowLookups(lambda: repository.macros, escape)  # doctest: +SKIP
        >>> lookups.asset_ids_with_digests((storage_models.Digest("sha256", "aa"),))  # doctest: +SKIP
        (4,)
    """

    def __init__(
        self,
        macros: Callable[[], Any],
        escape: Callable[[str | None], str | None],
    ) -> None:
        """
        Bind the macros provider and the scalar escaping the repository writes keys with.

        Example:
            >>> StorageRowLookups(lambda: None, lambda text: text)._escape("a")
            'a'


        :param macros: Returns the repository's current macros; called per lookup,
            so a rebound database is followed.
        :param escape: The repository's scalar-text escaping for storage keys.
        :return: None.
        """

        self._macros = macros
        self._escape = escape

    def asset_ids_with_digests(
        self, digests: Iterable[storage_models.Digest]
    ) -> tuple[manager_api.DigitalAssetID, ...] | None:
        """
        Name the Assets whose mirrored SHA-256 or BLAKE3 column holds a supplied digest.

        Any Asset sharing a digest value with the evidence is among those
        returned, so the result is a superset of the matches. Other algorithms
        live only in a record's envelope: when the evidence includes one, or no
        digest at all, return None so the caller scans.

        Example:
            >>> lookups.asset_ids_with_digests((storage_models.Digest("md5", "aa"),)) is None  # doctest: +SKIP
            True


        :param digests: Supplied digest evidence; repeated algorithms keep the last value.
        :return: Candidate Asset IDs in ascending order, or None when the search can't be narrowed.
        """

        supplied = {digest.algorithm: digest.value for digest in digests}
        if not supplied or not supplied.keys() <= MIRRORED_DIGEST_COLUMNS.keys():
            return None
        found: set[int] = set()
        for algorithm, value in supplied.items():
            column = MIRRORED_DIGEST_COLUMNS[algorithm]
            for row in self._macros().get_rows("digital_assets", where={column: value}):
                found.add(int(row["digital_asset_id"]))
        return tuple(cast(manager_api.DigitalAssetID, item) for item in sorted(found))

    def page_of_assets(
        self, offset: int, limit: int
    ) -> tuple[tuple[Mapping[str, Any], ...], int]:
        """
        Read one page of Asset rows by ID, and how many there are.

        Example:
            >>> rows, total = lookups.page_of_assets(0, 50)  # doctest: +SKIP


        :param offset: Rows to skip.
        :param limit: Most rows to return.
        :return: Rows on the page and the number of Asset rows in the catalogue.
        """

        macros = self._macros()
        rows, _ = macros.get_rows_page("digital_assets", limit=limit, offset=offset)
        return rows, int(macros.aggregate_rows("digital_assets")["count"])

    def replica_ids_at(
        self, location: storage_models.Location
    ) -> tuple[manager_api.ReplicaID, ...]:
        """
        Name the Replica rows recorded at one Store and key, in any state.

        The ``(asset_replica_store_id, asset_replica_storage_key)`` pair is
        uniquely indexed, so this reads at most a row or two. A Store with no
        row holds no Replicas.

        Example:
            >>> lookups.replica_ids_at(storage_models.Location(store_uuid, "a/b.epub"))  # doctest: +SKIP
            (12,)


        :param location: Store UUID and key to look up.
        :return: Matching Replica IDs in ascending order; empty when there are none.
        """

        macros = self._macros()
        key = self._escape(location.key)
        found: set[int] = set()
        for store_id in self.store_ids(location.store_ref):
            where = {
                "asset_replica_store_id": store_id,
                "asset_replica_storage_key": key,
            }
            for row in macros.get_rows("asset_replicas", where=where):
                found.add(int(row["asset_replica_id"]))
        return tuple(cast(manager_api.ReplicaID, item) for item in sorted(found))

    def replica_ids_for_asset(
        self, digital_asset_id: manager_api.DigitalAssetID
    ) -> tuple[manager_api.ReplicaID, ...]:
        """
        Name the Replica rows of one Asset, in any state, through the indexed Asset column.

        Example:
            >>> lookups.replica_ids_for_asset(3)  # doctest: +SKIP
            (7, 12)


        :param digital_asset_id: Owning Asset ID.
        :return: Replica IDs in ascending order; empty when there are none.
        """
        rows = self._macros().get_rows(
            "asset_replicas",
            where={"asset_replica_digital_asset_id": int(digital_asset_id)},
        )
        found = sorted({int(row["asset_replica_id"]) for row in rows})
        return tuple(cast(manager_api.ReplicaID, item) for item in found)

    def store_ids(self, store_ref: storage_models.StoreUUID) -> tuple[int, ...]:
        """
        Find a Store's row in the catalogue.

        Example:
            >>> lookups.store_ids(store_uuid)  # doctest: +SKIP
            (1,)


        :param store_ref: The Store's UUID.
        :return: Its row ID, or nothing if it isn't in the catalogue.
        """
        rows = self._macros().get_rows("stores", where={"store_uuid": str(store_ref)})
        return tuple(int(row["store_id"]) for row in rows)


class AssetRecordMapping(
    RepositoryRecordMapping[manager_api.DigitalAssetID, manager_api.DigitalAssetRecord]
):
    """
    Map Asset IDs to records, and find the few Assets that could hold given digests.

    Finding an existing Asset by its digests used to walk every record. The
    repository mirrors each Asset's SHA-256 and BLAKE3 values into indexed or
    searchable columns, so it can name the candidates directly; the caller still
    applies its full matching rule to each.

    Example:
        >>> mapping = AssetRecordMapping(get_one=get_one, load_all=load_all, upsert=save, remove=remove, ids_with_digests=lookup)  # doctest: +SKIP
        >>> mapping.ids_with_digests(digests)  # doctest: +SKIP
        (4, 9)
    """

    def __init__(
        self,
        *,
        ids_with_digests: Callable[
            [tuple[Any, ...]], tuple[manager_api.DigitalAssetID, ...] | None
        ],
        **callbacks: Any,
    ) -> None:
        """
        Retain the repository callbacks and the digest lookup.

        Example:
            >>> mapping = AssetRecordMapping(ids_with_digests=lookup, get_one=get_one, load_all=load_all, upsert=save, remove=remove)  # doctest: +SKIP


        :param ids_with_digests: Callable returning the sorted IDs of Assets holding
            any of the digests, or None when it cannot narrow the search.
        :param callbacks: The RepositoryRecordMapping callbacks.
        :return: None.
        """

        super().__init__(**callbacks)
        self._ids_with_digests = ids_with_digests

    def ids_with_digests(
        self, digests: tuple[Any, ...]
    ) -> tuple[manager_api.DigitalAssetID, ...] | None:
        """
        Return the sorted IDs of Assets holding any of the digests, or None if they can't be narrowed.

        Example:
            >>> mapping.ids_with_digests((Digest("sha256", "aa"),))  # doctest: +SKIP
            (4,)


        :param digests: Supplied digest evidence.
        :return: Candidate IDs in ascending order, or None to make the caller scan.
        """

        return self._ids_with_digests(digests)


class ReplicaRecordMapping(
    RepositoryRecordMapping[manager_api.ReplicaID, manager_api.ReplicaRecord]
):
    """
    Map Replica IDs to records, and find the Replica rows at one location.

    The repository keeps each Replica's Store and key in a uniquely indexed
    pair of columns, so a live-location check can read the one candidate
    instead of every Replica. The caller still applies its own rule to it.

    Example:
        >>> mapping = ReplicaRecordMapping(get_one=get_one, load_all=load_all, upsert=save, remove=remove, ids_at_location=lookup)  # doctest: +SKIP
        >>> mapping.ids_at_location(location)  # doctest: +SKIP
        (12,)
    """

    def __init__(
        self,
        *,
        ids_at_location: Callable[[Any], tuple[manager_api.ReplicaID, ...] | None],
        ids_for_asset: Callable[[Any], tuple[manager_api.ReplicaID, ...] | None]
        | None = None,
        in_store: Any | None = None,
        **callbacks: Any,
    ) -> None:
        """
        Retain the repository callbacks and the location lookup.

        Example:
            >>> mapping = ReplicaRecordMapping(ids_at_location=lookup, get_one=get_one, load_all=load_all, upsert=save, remove=remove)  # doctest: +SKIP


        :param ids_at_location: Callable returning the IDs of Replica rows at a
            location, or None when it cannot narrow the search.
        :param ids_for_asset: Optional callable returning the IDs of an Asset's
            Replica rows, or None when it cannot narrow the search.
        :param in_store: Optional StoreReads, for reading only one Store's Replicas.
        :param callbacks: The RepositoryRecordMapping callbacks.
        :return: None.
        """

        super().__init__(**callbacks)
        self._ids_at_location = ids_at_location
        self._ids_for_asset = ids_for_asset
        self.in_store = in_store

    def ids_at_location(
        self, location: Any
    ) -> tuple[manager_api.ReplicaID, ...] | None:
        """
        Return the IDs of Replica rows at a location, or None if they can't be narrowed.

        Example:
            >>> mapping.ids_at_location(location)  # doctest: +SKIP
            (12,)


        :param location: Store and key to look up.
        :return: Candidate IDs in ascending order, or None to make the caller scan.
        """

        return self._ids_at_location(location)

    def ids_for_asset(
        self, digital_asset_id: Any
    ) -> tuple[manager_api.ReplicaID, ...] | None:
        """
        Return the IDs of an Asset's Replica rows, or None if they can't be narrowed.

        Example:
            >>> mapping.ids_for_asset(3)  # doctest: +SKIP
            (7, 12)


        :param digital_asset_id: Owning Asset ID.
        :return: Candidate IDs in ascending order, or None to make the caller scan.
        """
        if self._ids_for_asset is None:
            return None
        return self._ids_for_asset(digital_asset_id)


__all__ = [
    "MIRRORED_DIGEST_COLUMNS",
    "AssetRecordMapping",
    "ReplicaRecordMapping",
    "StorageRowLookups",
]
