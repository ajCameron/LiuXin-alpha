"""
Describe what Core needs from the library facade it composes.

``CoreRuntime`` and ``CoreServices`` type their database with ``DatabaseAPI``,
the contract the database package publishes, because Core hands the database
on to services that require that contract. The library facade has no published
contract, so ``CoreLibrary`` lists the members Core calls, with the facade's
own signatures. Optional capabilities that Core probes with ``getattr``, such as
``close``, are not listed. ``LibraryServices`` and ``create_core`` still take the
concrete classes: they construct the graph and set storage on the database.

The protocol is a structural typing contract, not a runtime check. The concrete
``LiuXin_alpha.library.Library`` satisfies it.

Example:
    >>> from LiuXin_alpha.library import Library
    >>> library: CoreLibrary = Library(database=db)  # doctest: +SKIP
"""

from __future__ import annotations

import pathlib
from collections.abc import Iterator, Mapping
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from LiuXin_alpha.databases.api.database_api import DatabaseAPI
    from LiuXin_alpha.ingest.native_disk import NativeDiskReport
    from LiuXin_alpha.storage.api import (
        DigitalAssetRecord,
        Location,
        ReplicaID,
        ReplicaMode,
        ReplicaRecord,
        ReplicaRemovalReport,
        StoreAPI,
        StoreConfiguration,
        StoreUUID,
    )
    from LiuXin_alpha.storage.durable_manager import (
        StorageBootstrapReport,
        StorageManager,
    )
    from LiuXin_alpha.storage.reconcile import SquashfsArchivePublishReport


class CoreLibrary(Protocol):
    """
    List the library members Core calls.

    Each member has the signature of the ``Library`` method of the same name;
    see that method for its behaviour.

    Example:
        >>> library: CoreLibrary = runtime.library  # doctest: +SKIP
        >>> library.storage.iter_stores()  # doctest: +SKIP
    """

    @property
    def database(self) -> DatabaseAPI:
        """
        Return the database the library reads and writes.

        Example:
            >>> database = library.database  # doctest: +SKIP


        :return: The borrowed database.
        """
        ...

    @property
    def db(self) -> DatabaseAPI:
        """
        Return the database, under its short name.

        Example:
            >>> database = library.db  # doctest: +SKIP


        :return: The borrowed database.
        """
        ...

    @property
    def storage(self) -> StorageManager:
        """
        Return the storage manager that owns Stores, Assets and Replicas.

        Example:
            >>> manager = library.storage  # doctest: +SKIP


        :return: The borrowed storage manager.
        """
        ...

    def update_row_fields(
        self,
        *,
        table: str,
        row_id: int,
        updates: Mapping[str, Any],
    ) -> dict[str, Any]:
        """
        Update columns of one row. See ``Library.update_row_fields``.

        Example:
            >>> library.update_row_fields(table="works", row_id=7, updates={"work_title": "A"})  # doctest: +SKIP


        :param table: Table holding the row.
        :param row_id: Identity of the row.
        :param updates: Column values to write.
        :return: Report of the update.
        """
        ...

    def describe_row_delete_impact(
        self, *, table: str, row_id: int, sample_limit: int = ...
    ) -> dict[str, Any]:
        """
        Describe what deleting one row would affect. See ``Library.describe_row_delete_impact``.

        Example:
            >>> impact = library.describe_row_delete_impact(table="works", row_id=7)  # doctest: +SKIP


        :param table: Table holding the row.
        :param row_id: Identity of the row.
        :param sample_limit: Most linked rows to sample per linked table.
        :return: Report of the linked rows a delete would affect.
        """
        ...

    def delete_row(self, *, table: str, row_id: int) -> dict[str, Any]:
        """
        Delete one row. See ``Library.delete_row``.

        Example:
            >>> report = library.delete_row(table="works", row_id=7)  # doctest: +SKIP


        :param table: Table holding the row.
        :param row_id: Identity of the row.
        :return: Report of the delete.
        """
        ...

    def save_store_row(self, *, store_payload: Mapping[str, Any]) -> dict[str, Any]:
        """
        Create or update a Store row. See ``Library.save_store_row``.

        Example:
            >>> saved = library.save_store_row(store_payload={"store_name": "Disk"})  # doctest: +SKIP


        :param store_payload: Store columns to save.
        :return: The saved Store row.
        """
        ...

    def refresh_storage(
        self,
        *,
        startup_on_add: bool = ...,
        include_offline: bool = ...,
        clear_existing: bool = ...,
        strict: bool = ...,
    ) -> StorageBootstrapReport:
        """
        Reload the storage manager's Stores from the database. See ``Library.refresh_storage``.

        Example:
            >>> report = library.refresh_storage()  # doctest: +SKIP


        :param startup_on_add: Whether backends start as their Stores load.
        :param include_offline: Whether offline Store configurations load too.
        :param clear_existing: Whether loading replaces the registered Store facades.
        :param strict: Whether loading errors propagate and incomplete reports are rejected.
        :return: Report of the Stores loaded.
        """
        ...

    def iter_stores(self) -> Iterator[StoreAPI]:
        """
        Iterate over the loaded Stores. See ``Library.iter_stores``.

        Example:
            >>> stores = list(library.iter_stores())  # doctest: +SKIP


        :return: Iterator over the live Store facades.
        """
        ...

    def iter_files(self) -> Iterator[DigitalAssetRecord]:
        """
        Iterate over the managed Assets. See ``Library.iter_files``.

        Example:
            >>> assets = list(library.iter_files())  # doctest: +SKIP


        :return: Iterator over the Asset records.
        """
        ...

    def page_files(
        self, *, offset: int = 0, limit: int = 100
    ) -> tuple[tuple[DigitalAssetRecord, ...], int]:
        """
        Read one page of the managed Assets. See ``Library.page_files``.

        Example:
            >>> records, total = library.page_files(limit=50)  # doctest: +SKIP


        :param offset: Assets to skip.
        :param limit: Most Assets to return.
        :return: Records on the page and the number of Assets.
        """
        ...

    def add_file(
        self,
        file_bytes: bytes,
        metadata: Any | None = ...,
        *,
        store: StoreUUID | StoreConfiguration | StoreAPI | None = ...,
        name: str | None = ...,
        media_type: str | None = ...,
        original_name: str | None = ...,
        verify: bool = ...,
    ) -> DigitalAssetRecord:
        """
        Store bytes as a new managed Asset. See ``Library.add_file``.

        Example:
            >>> asset = library.add_file(b"data", name="book.epub")  # doctest: +SKIP


        :param file_bytes: Bytes to store.
        :param metadata: Optional metadata recorded with the Asset.
        :param store: Store to write to, or None for the default.
        :param name: Optional stored name.
        :param media_type: Optional MIME type.
        :param original_name: Optional original file name.
        :param verify: Whether the written bytes are verified.
        :return: The new Asset record.
        """
        ...

    def locate_file(
        self,
        asset: int | DigitalAssetRecord,
        *,
        store: StoreUUID | StoreConfiguration | StoreAPI | None = ...,
        mode: ReplicaMode = ...,
        verified: bool = ...,
    ) -> Location:
        """
        Find a Replica location for an Asset. See ``Library.locate_file``.

        Example:
            >>> location = library.locate_file(7)  # doctest: +SKIP


        :param asset: Asset identity or record.
        :param store: Store to look in, or None for any.
        :param mode: Replica mode to accept.
        :param verified: Whether only verified Replicas count.
        :return: Location of a matching Replica.
        """
        ...

    def delete_file(
        self,
        replica: ReplicaID | ReplicaRecord | int,
        *,
        delete_bytes: bool = ...,
        retain_tombstone: bool = ...,
    ) -> ReplicaRemovalReport:
        """
        Remove a Replica. See ``Library.delete_file``.

        Example:
            >>> report = library.delete_file(12)  # doctest: +SKIP


        :param replica: Replica identity or record.
        :param delete_bytes: Whether the stored bytes are deleted too.
        :param retain_tombstone: Whether a tombstone row is kept.
        :return: Report of the removal.
        """
        ...

    def register_unmanaged_disk(
        self,
        disk_path: str | pathlib.Path,
        *,
        store_name: str | None = ...,
        ebook_extensions: tuple[str, ...] | list[str] | set[str] | None = ...,
        source_label: str = ...,
        compute_hash: bool = ...,
        follow_symlinks: bool = ...,
        attach_store_links: bool = ...,
        refresh_storage_manager: bool = ...,
    ) -> NativeDiskReport:
        """
        Register a directory of files as an unmanaged disk Store. See ``Library.register_unmanaged_disk``.

        Example:
            >>> report = library.register_unmanaged_disk("/books")  # doctest: +SKIP


        :param disk_path: Directory to register.
        :param store_name: Optional Store name.
        :param ebook_extensions: File extensions to include, or None for the defaults.
        :param source_label: Label recorded as the files' source.
        :param compute_hash: Whether file hashes are computed.
        :param follow_symlinks: Whether symbolic links are followed.
        :param attach_store_links: Whether files are linked to the Store.
        :param refresh_storage_manager: Whether the storage manager reloads afterwards.
        :return: Report of the registration.
        """
        ...

    def publish_open_squashfs_store(
        self,
        *,
        store_id: int,
        output_archive: str | pathlib.Path | None = ...,
        compression: str = ...,
        deterministic: bool = ...,
        force: bool = ...,
        duplicate_verified_files: bool = ...,
        strict: bool = ...,
        refresh_storage_manager: bool = ...,
    ) -> SquashfsArchivePublishReport:
        """
        Publish an open squashfs Store as an archive. See ``Library.publish_open_squashfs_store``.

        Example:
            >>> report = library.publish_open_squashfs_store(store_id=3)  # doctest: +SKIP


        :param store_id: Identity of the open squashfs Store.
        :param output_archive: Archive path, or None for the Store root.
        :param compression: Squashfs compression name.
        :param deterministic: Whether the archive is built reproducibly.
        :param force: Whether an existing archive is replaced.
        :param duplicate_verified_files: Whether verified files also get legacy duplicate rows for later Asset/Replica adoption.
        :param strict: Whether reportable publication errors raise.
        :param refresh_storage_manager: Whether the storage manager reloads afterwards.
        :return: Report of the publication.
        """
        ...

    def publish_squashfs_archive_from_file_ids(
        self,
        *,
        file_ids: Any,
        archive_path: str | pathlib.Path,
        store_name: str | None = ...,
        compression: str = ...,
        deterministic: bool = ...,
        force: bool = ...,
        strict: bool = ...,
        refresh_storage_manager: bool = ...,
    ) -> SquashfsArchivePublishReport:
        """
        Publish selected files as a squashfs archive Store. See ``Library.publish_squashfs_archive_from_file_ids``.

        Example:
            >>> report = library.publish_squashfs_archive_from_file_ids(file_ids=[1], archive_path="a.sqfs")  # doctest: +SKIP


        :param file_ids: Identities of the files to publish.
        :param archive_path: Archive path to write.
        :param store_name: Optional Store name.
        :param compression: Squashfs compression name.
        :param deterministic: Whether the archive is built reproducibly.
        :param force: Whether an existing archive is replaced.
        :param strict: Whether reportable publication errors raise.
        :param refresh_storage_manager: Whether the storage manager reloads afterwards.
        :return: Report of the publication.
        """
        ...


__all__ = ["CoreLibrary"]
