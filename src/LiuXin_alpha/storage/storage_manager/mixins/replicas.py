"""
Implement Replica lookup, byte replication, observation updates, and claim removal.

Store operations precede or follow separate manager metadata transactions. The
methods expose recorded outcomes and typed failures without providing rollback of
completed physical changes when a later phase fails.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator
from typing import Any, override
from uuid import uuid4

from LiuXin_alpha.storage.api import errors as storage_errors
from LiuXin_alpha.storage.api import models as storage_models
from LiuXin_alpha.storage.api import placement_hints_api
from LiuXin_alpha.storage.api import storage_manager_api as manager_api
from LiuXin_alpha.storage.operation_context import (
    aside,
    checked_reader,
    checkpoint,
)
from LiuXin_alpha.storage.storage_manager.mixins._state import _StorageManagerState

# How often a file is checked again because somebody else changed its record meanwhile.
LOOKS_AT_A_CHANGING_FILE = 3


class ReplicaLifecycleMixin(_StorageManagerState):
    """
    Manage Replica claims and coordinate their recorded observations with Store operations.

    The mixin uses shared allocation, selection, inspection, and repository hooks. Byte
    publication/deletion occurs separately from metadata transactions, so errors can leave completed
    byte changes or earlier recorded observations in place. A retained claim is not proof that
    physical bytes remain readable.

    Example:
        >>> replica = manager.replicate_digital_asset(asset_id, destination_store_ref=archive_uuid)  # doctest: +SKIP
    """

    @override
    def get_replica_record(
        self,
        replica_id: manager_api.ReplicaID,
    ) -> manager_api.ReplicaRecord:
        """
        Look up the exact Replica key under the manager lock.

        A mapping KeyError becomes ReplicaNotFound with the original error chained. Other repository
        failures propagate; no physical Store operation occurs.

        Example:
            >>> replica = manager.get_replica_record(replica_id)  # doctest: +SKIP


        :param replica_id: Manager-assigned Replica ID to resolve.
        :return: Retained Replica record for the requested identity.
        """

        with self._lock:
            try:
                return self._replicas[replica_id]
            except KeyError as error:
                raise manager_api.ReplicaNotFound(
                    f"Replica {replica_id} is not registered."
                ) from error

    @override
    def iter_replica_records(
        self,
        *,
        digital_asset_id: manager_api.DigitalAssetID | None = None,
        store_ref: storage_models.StoreUUID | None = None,
        mode: manager_api.ReplicaMode | None = None,
    ) -> Iterator[manager_api.ReplicaRecord]:
        """
        Capture Replica records under the lock in ascending ID-key order, applying every supplied
        filter.

        Asset and Store filters compare by equality; mode compares by enum identity and is not
        coerced from strings. With an Asset filter, a mapping offering ``ids_for_asset`` names
        that Asset's Replicas, so only those are read; with only a Store filter, one offering
        ``in_store`` reads only that Store's. State is not filtered, so deleted or
        unavailable claims remain eligible. The returned tuple iterator retains record references
        rather than deep copies.

        Example:
            >>> replicas = tuple(manager.iter_replica_records(store_ref=store_uuid))  # doctest: +SKIP


        :param digital_asset_id: Optional exact owning Asset ID; None omits this comparison.
        :param store_ref: Optional exact Store UUID compared with each record Location.
        :param mode: Optional mode singleton compared with is; None includes every mode.
        :return: Iterator over the captured matching records, including any matching tombstones.
        """

        narrow = getattr(self._replicas, "ids_for_asset", None)
        in_store = getattr(self._replicas, "in_store", None)
        with self._lock:
            ids = (
                None
                if digital_asset_id is None or narrow is None
                else narrow(digital_asset_id)
            )
            known = (
                self._replicas
                if store_ref is None or in_store is None or ids is not None
                else in_store.records(store_ref)
            )
            pairs = (
                sorted(known.items())
                if ids is None
                else [
                    (replica_id, record)
                    for replica_id in ids
                    if (record := self._replicas.get(replica_id)) is not None
                ]
            )
            records = tuple(
                record
                for _, record in pairs
                if (
                    digital_asset_id is None
                    or record.digital_asset_id == digital_asset_id
                )
                and (store_ref is None or record.location.store_ref == store_ref)
                and (mode is None or record.mode is mode)
            )
        return iter(records)

    @override
    def iter_store_files(
        self, store_ref: storage_models.StoreUUID
    ) -> Iterator[tuple[manager_api.DigitalAssetID, str, int | None]]:
        """
        List a Store's readable files from its catalogue columns where the registry can.

        Example:
            >>> files = tuple(manager.iter_store_files(store_uuid))  # doctest: +SKIP


        :param store_ref: The Store's UUID.
        :return: Asset ID, key, and the Asset's size where known, in Replica order.
        """

        with self._lock:
            in_store = getattr(self._replicas, "in_store", None)
            files = None if in_store is None else in_store.files(store_ref)
        if files is None:
            yield from super().iter_store_files(store_ref)
            return
        for replica_id, asset_id, key, size in files:
            if key is None:
                key = self.get_replica_record(replica_id).location.key
            yield asset_id, key, size

    @override
    def page_store_files(
        self, store_ref: storage_models.StoreUUID, *, after: int = 0, limit: int = 1000
    ) -> tuple[list[tuple[manager_api.DigitalAssetID, str, int | None]], int | None]:
        """
        List some of a Store's readable files from its catalogue columns where the registry can.

        Example:
            >>> files, last = manager.page_store_files(store_uuid, after=0)  # doctest: +SKIP


        :param store_ref: The Store's UUID.
        :param after: What the last call returned, or 0 to start.
        :param limit: Most Replicas to look at.
        :return: The files as in ``iter_store_files``, and where to go on, or None at the end.
        """

        with self._lock:
            in_store = getattr(self._replicas, "in_store", None)
            page = (
                None
                if in_store is None
                else in_store.files_page(store_ref, after, limit)
            )
        if page is None:
            return super().page_store_files(store_ref, after=after, limit=limit)
        return [
            (
                asset_id,
                self.get_replica_record(replica_id).location.key
                if key is None
                else key,
                size,
            )
            for replica_id, asset_id, key, size in page[0]
        ], page[1]

    def _store_reads(self) -> Any | None:
        """Give the column reads, where the registry is a database which has them."""
        return getattr(self._replicas, "in_store", None)

    @override
    def list_store_claims(
        self, store_ref: storage_models.StoreUUID
    ) -> list[manager_api.StoreClaim]:
        """
        List a Store's claims from its catalogue columns where the registry can.

        Example:
            >>> claims = manager.list_store_claims(store_uuid)  # doctest: +SKIP


        :param store_ref: The Store's UUID.
        :return: Its Replicas which aren't deleted, in ID order.
        """

        reads = self._store_reads()
        if reads is None:
            return super().list_store_claims(store_ref)
        with self._lock:
            claims: list[manager_api.StoreClaim] = reads.claims(store_ref)
        return claims

    @override
    def list_replica_ids(
        self,
        states: Collection[manager_api.ReplicaState],
        *,
        offset: int = 0,
        limit: int | None = None,
    ) -> tuple[list[manager_api.ReplicaID], int]:
        """
        List some Replicas by state from catalogue columns where the registry can.

        Example:
            >>> found, total = manager.list_replica_ids({ReplicaState.MISSING}, limit=10)  # doctest: +SKIP


        :param states: The states to look for.
        :param offset: How many to leave out at the start.
        :param limit: Most to list; None for all.
        :return: The lowest IDs first, and how many there are in all.
        """

        reads = self._store_reads()
        if reads is None:
            return super().list_replica_ids(states, offset=offset, limit=limit)
        with self._lock:
            page: tuple[list[manager_api.ReplicaID], int] = reads.replica_ids(
                states, offset, limit
            )
        return page

    @override
    def list_digital_asset_ids(
        self, *, limit: int | None = None
    ) -> tuple[list[manager_api.DigitalAssetID], int]:
        """
        List the first Assets from catalogue columns where the registry can.

        Example:
            >>> found, total = manager.list_digital_asset_ids(limit=100)  # doctest: +SKIP


        :param limit: Most to list; None for all.
        :return: The lowest IDs first, and how many there are in all.
        """

        reads = self._store_reads()
        if reads is None:
            return super().list_digital_asset_ids(limit=limit)
        with self._lock:
            page: tuple[list[manager_api.DigitalAssetID], int] = reads.asset_ids(limit)
        return page

    @override
    def replicate_digital_asset(
        self,
        digital_asset_id: manager_api.DigitalAssetID,
        *,
        destination_store_ref: storage_models.StoreUUID | None = None,
        source_replica_id: manager_api.ReplicaID | None = None,
        placement_hints: placement_hints_api.StoragePlacementHints | None = None,
        mode: manager_api.ReplicaMode = manager_api.ReplicaMode.ACTIVE,
        verify: bool = True,
    ) -> manager_api.ReplicaRecord:
        """
        Select or resolve a source, publish its bytes to a destination, then register and optionally
        verify the copy.

        An explicit source must belong to the Asset but is not otherwise selected by health or mode
        here. None placement hints inherit the source record's value; an explicit value replaces it.
        Destination checks cover configuration, mode, availability, writability, creation
        capability, and declared size through shared hooks.

        After allocation, the source reader context feeds Store.put with expected size and the
        preferred digest (SHA-256 when present). The read adds no version precondition. Source
        cleanup finishes before the PRESENT Replica claim is registered, so close or registration
        failures can leave published bytes without the new claim; no rollback is added.

        With verify enabled, verify_replica records its report and the latest record is fetched
        again. An unhealthy report does not itself raise or trigger removal: the returned record can
        be CORRUPT or UNAVAILABLE. Later errors can leave the published bytes and earlier metadata
        changes in place.

        Example:
            >>> replica = manager.replicate_digital_asset(asset_id, destination_store_ref=archive_uuid, verify=True)  # doctest: +SKIP


        :param digital_asset_id: Manager-assigned atomic Asset ID to resolve.
        :param destination_store_ref: Destination Store UUID, or None to resolve the current default.
        :param source_replica_id: Explicit source claim, or None to use select_replica.
        :param placement_hints: Destination override, or None to retain the source claim's advisory hints.
        :param mode: Requested destination mode checked against Store configuration.
        :param verify: Whether to inspect the registered copy and return its refreshed record.
        :return: Newly registered Replica record, refreshed after optional verification; healthy state is not guaranteed.
        """

        asset_record = self.get_digital_asset_record(digital_asset_id)
        source_record = (
            self.select_replica(digital_asset_id)
            if source_replica_id is None
            else self.get_replica_record(source_replica_id)
        )
        if source_record.digital_asset_id != digital_asset_id:
            raise storage_errors.StoragePreconditionFailed(
                "source Replica belongs to another Digital Asset."
            )
        effective_placement_hints = (
            source_record.placement_hints
            if placement_hints is None
            else placement_hints
        )
        destination_store_ref = (
            self.get_default_store_ref()
            if destination_store_ref is None
            else destination_store_ref
        )
        lost = self.find_lost_replica(digital_asset_id, destination_store_ref)
        store = self._require_writable_destination(
            destination_store_ref,
            mode if lost is None else lost.mode,
            expected_size=asset_record.size_bytes,
        )
        location = (
            self._allocate_asset_location(
                store,
                asset_record,
                placement_hints=effective_placement_hints,
            )
            if lost is None
            else lost.location
        )
        if lost is None:
            self._require_unclaimed(location)
        try:
            with aside(), self.get(source_record.location) as source:
                checkpoint()
                store.put(
                    location,
                    checked_reader(source),
                    expected_size=asset_record.size_bytes,
                    expected_digest=self._preferred_digest(asset_record),
                    placement_hints=effective_placement_hints,
                )
        except storage_errors.StorageAlreadyExists:
            self._require_bytes_at(location, asset_record)
        present = manager_api.ReplicaObservation(manager_api.ReplicaState.PRESENT)
        if lost is None:
            replica_record = self._claimed_meanwhile(
                digital_asset_id, location, mode
            ) or self._add_replica(
                manager_api.ReplicaDeclaration(
                    digital_asset_id,
                    location,
                    mode,
                    present,
                    placement_hints=effective_placement_hints,
                )
            )
        else:
            replica_record = self._update_replica_observation(lost.replica_id, present)
        if verify:
            self.verify_replica(replica_record.replica_id)
            replica_record = self.get_replica_record(replica_record.replica_id)
        return replica_record

    def _require_unclaimed(self, location: storage_models.Location) -> None:
        """
        Refuse to copy a file to where the catalogue has one already.

        Example:
            >>> manager._require_unclaimed(location)  # doctest: +SKIP


        :param location: Where the copy would go.
        :return: None if nothing is recorded there.
        """
        with self._lock:
            if self._live_replica_at_locked(location) is not None:
                raise storage_errors.StoragePreconditionFailed(
                    "Location already has a live Replica claim."
                )

    def _claimed_meanwhile(
        self,
        digital_asset_id: manager_api.DigitalAssetID,
        location: storage_models.Location,
        mode: manager_api.ReplicaMode,
    ) -> manager_api.ReplicaRecord | None:
        """
        Find the copy which somebody else recorded while the same one was being made.

        Nothing was recorded there when the copying began, and both put the same bytes there,
        so this is the copy which was asked for.

        Example:
            >>> manager._claimed_meanwhile(asset_id, location, mode)  # doctest: +SKIP


        :param digital_asset_id: The file.
        :param location: Where its copy went.
        :param mode: What the copy is for. One for something else is no substitute.
        :return: The record, or None if there is none.
        """
        with self._lock:
            there = self._live_replica_at_locked(location)
        if (
            there is None
            or there.digital_asset_id != digital_asset_id
            or there.mode is not mode
        ):
            return None
        return there

    def find_lost_replica(
        self,
        digital_asset_id: manager_api.DigitalAssetID,
        store_ref: storage_models.StoreUUID,
    ) -> manager_api.ReplicaRecord | None:
        """
        Return an Asset's recorded copy in a Store if a fresh look finds it gone.

        Its bytes can then be put back in the same place, under the same record. What was
        last recorded isn't enough: the file may have come back, or gone since. A copy
        which is damaged, or can't be looked at, is not lost, so nothing may replace it.

        Example:
            >>> manager.find_lost_replica(asset_id, store_uuid)  # doctest: +SKIP


        :param digital_asset_id: Asset whose copy may be gone.
        :param store_ref: Store which should hold it.
        :return: The copy, now recorded as missing, or None.
        """
        asset_record = self.get_digital_asset_record(digital_asset_id)
        for record in self.iter_replica_records(
            digital_asset_id=digital_asset_id, store_ref=store_ref
        ):
            if record.state in (
                manager_api.ReplicaState.DELETING,
                manager_api.ReplicaState.DELETED,
            ):
                continue
            report = self._inspect_replica(
                record, asset_record, calculate_digests=False
            )
            if report.state is not manager_api.ReplicaState.MISSING:
                continue
            if record.state is not manager_api.ReplicaState.MISSING:
                self.verify_replica(record.replica_id, calculate_digests=False)
                record = self.get_replica_record(record.replica_id)
            if record.state is manager_api.ReplicaState.MISSING:
                return record
        return None

    def plan_replica_copy(
        self,
        source: storage_models.Location,
        destination_store_ref: storage_models.StoreUUID,
        *,
        mode: manager_api.ReplicaMode = manager_api.ReplicaMode.ACTIVE,
    ) -> tuple[
        manager_api.DigitalAssetRecord,
        manager_api.ReplicaRecord | None,
        storage_models.Location,
    ]:
        """
        Say where a copy of a registered file belongs, or which copy already exists there.

        This is the first half of :meth:`replicate_digital_asset`, for a caller which moves
        the bytes itself and then calls :meth:`record_replica_copy`. It reserves nothing.

        Example:
            >>> asset, existing, location = manager.plan_replica_copy(source, store_uuid)  # doctest: +SKIP


        :param source: Address of the registered file.
        :param destination_store_ref: Store which should hold the copy.
        :param mode: Mode the copy should have.
        :return: The Asset, a copy believed readable if there is one, and the copy's address.
        :raises StoragePreconditionFailed: Nothing is registered at ``source``.
        """
        with self._lock:
            claimed = self._live_replica_at_locked(source)
        if claimed is None:
            raise storage_errors.StoragePreconditionFailed(
                "No Digital Asset is registered at the source Location."
            )
        asset = self.get_digital_asset_record(claimed.digital_asset_id)
        for replica in self.iter_replica_records(
            digital_asset_id=asset.digital_asset_id,
            store_ref=destination_store_ref,
            mode=mode,
        ):
            if replica.observation.state in (
                manager_api.ReplicaState.PRESENT,
                manager_api.ReplicaState.UNVERIFIED,
                manager_api.ReplicaState.VERIFIED,
            ):
                return asset, replica, replica.location
        store = self._require_writable_destination(
            destination_store_ref, mode, expected_size=asset.size_bytes
        )
        return asset, None, self._allocate_asset_location(store, asset)

    def record_replica_copy(
        self,
        digital_asset_id: manager_api.DigitalAssetID,
        location: storage_models.Location,
        observation: manager_api.ReplicaObservation,
        *,
        mode: manager_api.ReplicaMode = manager_api.ReplicaMode.ACTIVE,
    ) -> manager_api.ReplicaRecord:
        """
        Record what was found at an Asset's copy: a new Replica, or new evidence for one.

        The caller answers for the observation; no bytes are read.

        Example:
            >>> manager.record_replica_copy(asset_id, location, observation)  # doctest: +SKIP


        :param digital_asset_id: Asset the bytes were compared with.
        :param location: Address of the copy.
        :param observation: What the caller found there.
        :param mode: Mode for a new Replica; a known one keeps its own.
        :return: The new or updated Replica.
        :raises StoragePreconditionFailed: Another Asset claims the address.
        """
        with self._lock:
            claimed = self._live_replica_at_locked(location)
        if claimed is None:
            return self._add_replica(
                manager_api.ReplicaDeclaration(
                    digital_asset_id, location, mode, observation
                )
            )
        if claimed.digital_asset_id != digital_asset_id:
            raise storage_errors.StoragePreconditionFailed(
                "Location is already claimed by another Digital Asset."
            )
        return self._update_replica_observation(
            claimed.replica_id, observation, if_revision=claimed.revision
        )

    def plan_identified_copy(
        self,
        size_bytes: int,
        digest: storage_models.Digest,
        destination_store_ref: storage_models.StoreUUID,
        *,
        name: str | None = None,
    ) -> tuple[bool, storage_models.Location]:
        """
        Say where a Store keeps some bytes, or should, when nothing else is known of them.

        This is the first half of :meth:`ingest_identified_stream`, for a caller which moves
        the bytes itself and then calls :meth:`record_identified_copy`. It changes nothing.
        A recorded copy which has gone missing is put back at its own address.

        Example:
            >>> exists, location = manager.plan_identified_copy(9, digest, store_uuid)  # doctest: +SKIP


        :param size_bytes: How many bytes there are.
        :param digest: Their SHA-256.
        :param destination_store_ref: Store which should hold them.
        :param name: A file name which the Store may take into account.
        :return: Whether a readable copy is recorded there, and the address.
        """
        asset = self.find_digital_asset_record_by_digest(digest, size_bytes=size_bytes)
        lost = None
        if asset is not None:
            for known in self.iter_replica_records(
                digital_asset_id=asset.digital_asset_id,
                store_ref=destination_store_ref,
                mode=manager_api.ReplicaMode.ACTIVE,
            ):
                if self._record_is_readable(known):
                    return True, known.location
            lost = self.find_lost_replica(asset.digital_asset_id, destination_store_ref)
        store = self._require_writable_destination(
            destination_store_ref,
            manager_api.ReplicaMode.ACTIVE if lost is None else lost.mode,
            expected_size=size_bytes,
        )
        if lost is not None:
            return False, lost.location
        try:
            return False, store.allocate_location(
                expected_size=size_bytes, expected_digest=digest, name_hint=name
            )
        except storage_errors.StoreUnsupportedOperation:
            return False, store.location(uuid4().hex)

    def record_identified_copy(
        self,
        size_bytes: int,
        digest: storage_models.Digest,
        location: storage_models.Location,
        observation: manager_api.ReplicaObservation,
        *,
        metadata: manager_api.DigitalAssetMetadata,
    ) -> manager_api.DigitalAssetIngestResult:
        """
        Record bytes which the caller has put in a Store and read back.

        The caller answers for the observation; no bytes are read. Called inside a
        transaction, the Asset and its Replica are recorded together or not at all.

        Example:
            >>> result = manager.record_identified_copy(  # doctest: +SKIP
            ...     9, digest, location, observation, metadata=metadata
            ... )


        :param size_bytes: How many bytes there are.
        :param digest: Their SHA-256.
        :param location: Where they are, from :meth:`plan_identified_copy`.
        :param observation: What the caller found there.
        :param metadata: Describes a new Asset. A known one keeps its own.
        :return: The Asset and Replica, and which of them are new.
        """
        policies = self._placement_policy_ids(location.store_ref)
        known = self.find_digital_asset_record_by_digest(digest, size_bytes=size_bytes)
        asset = known or self.declare_digital_asset(
            manager_api.DigitalAssetDeclaration(
                size_bytes, (digest,), metadata, *policies
            )
        )
        with self._lock:
            placed = self._live_replica_at_locked(location) is not None
        if known is not None and not placed:
            asset = self._capture_first_placement_policies(asset, *policies)
        replica = self.record_replica_copy(
            asset.digital_asset_id, location, observation
        )
        return manager_api.DigitalAssetIngestResult(
            uuid4(),
            asset,
            replica,
            asset_created=known is None,
            replica_created=not placed,
            deduplicated=known is not None,
            verified=replica.state is manager_api.ReplicaState.VERIFIED,
        )

    @override
    def verify_replica(
        self,
        replica_id: manager_api.ReplicaID,
        *,
        calculate_digests: bool = True,
    ) -> manager_api.ReplicaVerificationReport:
        """
        Inspect a Replica against its Asset and persist the resulting observation before returning
        the report.

        The shared inspector translates selected storage failures into MISSING or UNAVAILABLE
        reports and identifies size/digest disagreement as CORRUPT. Digest inspection can trust an
        authoritative SHA-256 stat value or calculate expected algorithms; disabling it leaves
        matching-size evidence PRESENT rather than VERIFIED. Unexpected lookup or inspection errors
        can propagate.

        The report becomes an observation with error messages joined by semicolons, then the update
        hook replaces metadata and advances revision/generation. Observation validation or
        persistence can fail after inspection. This method does not require the report to be
        healthy. The initial record revision guards the update. If somebody else recorded the same
        finding during the inspection, nothing is left to record. If they recorded another one, or
        the Store was opened anew, the file is inspected again, up to three times in all. Deleted claims, and ones about to be deleted, are refused rather than reviving
        evidence after a concurrent deletion.

        Example:
            >>> report = manager.verify_replica(replica_id, calculate_digests=True)  # doctest: +SKIP


        :param replica_id: Manager-assigned Replica ID to resolve.
        :param calculate_digests: Whether the inspector obtains digest evidence in addition to stat size/existence.
        :return: Inspection report after its observation update succeeds, including unhealthy outcomes.
        """

        looks_left = LOOKS_AT_A_CHANGING_FILE
        while True:
            looks_left -= 1
            record = self.get_replica_record(replica_id)
            asset_record = self.get_digital_asset_record(record.digital_asset_id)
            store = self._stores.get(record.location.store_ref)
            report = self._inspect_replica(
                record,
                asset_record,
                calculate_digests=calculate_digests,
            )
            if (
                looks_left
                and report.state is manager_api.ReplicaState.UNAVAILABLE
                and self._stores.get(record.location.store_ref) is not store
            ):
                # The Store was opened anew meanwhile, which says nothing about the file.
                continue
            observation = manager_api.ReplicaObservation(
                report.state,
                observed_size_bytes=report.observed_size_bytes,
                observed_digests=report.observed_digests,
                checked_at=report.checked_at,
                failure_reason="; ".join(report.errors) if report.errors else None,
            )
            try:
                self._update_replica_observation(
                    replica_id, observation, if_revision=record.revision
                )
            except storage_errors.StoragePreconditionFailed:
                # Somebody else may have checked or added the same file meanwhile.
                state = self._state_since(record)
                if state is None:
                    raise
                if state is report.state or (
                    report.healthy and state is manager_api.ReplicaState.VERIFIED
                ):
                    return report  # They found the same, and it is recorded.
                if not looks_left:
                    raise
                continue
            return report

    def _state_since(
        self, looked_at: manager_api.ReplicaRecord
    ) -> manager_api.ReplicaState | None:
        """
        Say how a file is recorded now, if somebody else changed that during a look at it.

        Example:
            >>> manager._state_since(record)  # doctest: +SKIP
            <ReplicaState.VERIFIED: 'verified'>


        :param looked_at: The record as it was before the look.
        :return: The state, or None if nothing changed, or the file was removed or is about to be.
        """
        record = self._replicas.get(looked_at.replica_id)
        if (
            record is None
            or record.revision == looked_at.revision
            or record.state
            in (manager_api.ReplicaState.DELETED, manager_api.ReplicaState.DELETING)
        ):
            return None
        return record.state

    @override
    def verify_digital_asset(
        self,
        digital_asset_id: manager_api.DigitalAssetID,
        *,
        replica_ids: Iterable[manager_api.ReplicaID] | None = None,
        stop_after_first_healthy: bool | None = None,
        all_replicas: bool | None = None,
    ) -> manager_api.DigitalAssetVerificationReport:
        """
        Resolve the Asset and selected claims before sequentially verifying records in the chosen
        order.

        The Asset lookup precedes argument-conflict checks. Explicit IDs are materialized, required
        to be nonempty and unique, then all resolved and checked for ownership and nondeleted state
        before any verification. An implicit selection captures the manager's ID-ordered records and
        excludes DELETED enum instances.

        The default stops after the first healthy report for an implicit scan and checks all
        explicit selections. all_replicas supplies the inverse stop policy and conflicts with any
        explicit stop_after_first_healthy value. Each verification can persist an observation; later
        failures do not undo earlier results. An implicit scan with no eligible claims returns an
        empty, unreadable aggregate.

        Example:
            >>> report = manager.verify_digital_asset(asset_id, replica_ids=(second_id, first_id))  # doctest: +SKIP


        :param digital_asset_id: Manager-assigned atomic Asset ID to resolve.
        :param replica_ids: Exact ordered subset to resolve before inspecting, or None to capture nondeleted claims.
        :param stop_after_first_healthy: Optional early-stop flag; defaults to true only for an implicit scan.
        :param all_replicas: Optional inverse stop flag; rejected whenever stop_after_first_healthy is also supplied.
        :return: Aggregate containing only reports produced before completion or a successful early stop; errors propagate instead of returning a partial aggregate.
        """

        self.get_digital_asset_record(digital_asset_id)
        if all_replicas is not None and stop_after_first_healthy is not None:
            raise ValueError(
                "all_replicas and stop_after_first_healthy are mutually exclusive."
            )
        if all_replicas is not None:
            stop_after_first_healthy = not all_replicas
        selected_ids = None if replica_ids is None else tuple(replica_ids)
        if selected_ids is not None:
            if not selected_ids:
                raise ValueError("replica_ids must not be empty when supplied.")
            if len(selected_ids) != len(set(selected_ids)):
                raise ValueError("replica_ids must not contain duplicates.")
            records = tuple(
                self.get_replica_record(replica_id) for replica_id in selected_ids
            )
            for record in records:
                if record.digital_asset_id != digital_asset_id:
                    raise storage_errors.StoragePreconditionFailed(
                        "selected Replica belongs to another Digital Asset."
                    )
                if record.state is manager_api.ReplicaState.DELETED:
                    raise storage_errors.StoragePreconditionFailed(
                        "selected Replica has been deleted."
                    )
        else:
            records = tuple(
                record
                for record in self.iter_replica_records(
                    digital_asset_id=digital_asset_id
                )
                if record.state is not manager_api.ReplicaState.DELETED
            )
        should_stop = (
            selected_ids is None
            if stop_after_first_healthy is None
            else stop_after_first_healthy
        )
        reports: list[manager_api.ReplicaVerificationReport] = []
        for record in records:
            report = self.verify_replica(record.replica_id)
            reports.append(report)
            if report.healthy and should_stop:
                break
        return manager_api.DigitalAssetVerificationReport(
            digital_asset_id,
            tuple(reports),
        )

    @override
    def verify_composite_digital_asset(
        self,
        composite_digital_asset_id: manager_api.CompositeDigitalAssetID,
        *,
        all_replicas: bool = False,
    ) -> manager_api.CompositeDigitalAssetVerificationReport:
        """
        Verify each distinct atomic member once and project the result onto every relationship.

        The Composite record is resolved before any physical inspection. Membership order drives
        the returned report. A per-call dictionary reuses the first atomic report for repeated Asset
        identities; consequently repeated relationships do not trigger additional reads or
        observation updates. Every member, including optional ones, is inspected. Atomic reports
        with no nondeleted claims remain valid unreadable evidence rather than raising.

        ``all_replicas`` is forwarded to every first atomic verification. Unexpected errors abort
        aggregation, but observation updates completed for earlier Assets are not rolled back.

        Example:
            >>> report = manager.verify_composite_digital_asset(composite_id)  # doctest: +SKIP

        :param composite_digital_asset_id: Registered Composite identity whose declared members are verified.
        :param all_replicas: Whether each distinct member verifies every nondeleted claim.
        :return: Ordered relationship-specific evidence retaining the selected Composite record.
        """

        record = self.get_composite_digital_asset_record(composite_digital_asset_id)
        by_asset: dict[
            manager_api.DigitalAssetID,
            manager_api.DigitalAssetVerificationReport,
        ] = {}
        member_reports: list[
            manager_api.CompositeDigitalAssetMemberVerificationReport
        ] = []
        for membership in record.members:
            verification = by_asset.get(membership.digital_asset_id)
            if verification is None:
                verification = self.verify_digital_asset(
                    membership.digital_asset_id,
                    all_replicas=all_replicas,
                )
                by_asset[membership.digital_asset_id] = verification
            member_reports.append(
                manager_api.CompositeDigitalAssetMemberVerificationReport(
                    membership,
                    verification,
                )
            )
        return manager_api.CompositeDigitalAssetVerificationReport(
            record,
            tuple(member_reports),
        )

    @override
    def forget_replica(
        self,
        replica_id: manager_api.ReplicaID,
        *,
        require_bytes_absent: bool = True,
        if_revision: str | None = None,
    ) -> bool:
        """
        Remove a claim after optional absence evidence and revision checks, without deleting bytes.

        Read the record under the lock and return False if absent, then check the optional revision.
        When absence is required, only StoreNotFound from stat is accepted; successful stat raises
        StoragePreconditionFailed and other errors propagate. The record is fetched again inside the
        metadata transaction, the revision is checked again, and deletion advances Replica
        generation.

        The storage observation and metadata deletion are separate operations. With no revision
        supplied, this is not an atomic proof that bytes remain absent or that the record stayed
        unchanged between checks.

        Example:
            >>> removed = manager.forget_replica(replica_id, if_revision=replica.revision)  # doctest: +SKIP


        :param replica_id: Manager-assigned Replica ID to resolve.
        :param require_bytes_absent: Whether a StoreNotFound observation is required before entering the metadata mutation.
        :param if_revision: Expected current revision, or None to omit the optimistic precondition.
        :return: True after removing the claim, or False if absent at either record lookup; precondition and storage errors propagate.
        """

        with self._lock:
            record = self._replicas.get(replica_id)
        if record is None:
            return False
        self._check_revision(record.revision, if_revision)
        if require_bytes_absent:
            try:
                self.stat(record.location)
            except storage_errors.StoreNotFound:
                pass
            else:
                raise storage_errors.StoragePreconditionFailed(
                    "Replica bytes still exist at the claimed Location."
                )
        with self._lock, self._metadata_transaction():
            current = self._replicas.get(replica_id)
            if current is None:
                return False
            self._check_revision(current.revision, if_revision)
            if current.state is manager_api.ReplicaState.DELETING:
                raise storage_errors.StoragePreconditionFailed(
                    "Replica has a pending deletion reservation."
                )
            del self._replicas[replica_id]
            self._replica_generation += 1
            return True


__all__ = ["ReplicaLifecycleMixin"]
