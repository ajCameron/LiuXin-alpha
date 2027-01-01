"""
Save the covers found inside books, in the Store that the library's setting names.

A plan's reader keeps each planned book's cover in ``ingest-plans/covers`` beside the
catalogue, named by its SHA-256. Applying the plan puts it in a Store as a Digital Asset,
records it as an image, and links that to the book's Work. So Core, which applies plans,
never opens a book again to find its cover.

The library setting ``cover_store`` says where covers go:

* ``book`` (used when nothing is set): the book's own Store, or the default Store when
  that one can't be written to. If neither can, the library's only other Store that can;
* ``default``: always the default Store;
* a Store's name or UUID: always that Store;
* ``off``: nowhere.

Example:
    >>> cover_choice({})
    'book'
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from LiuXin_alpha.configuration import configuration_paths
from LiuXin_alpha.databases.hidden_passwords import name_for_address
from LiuXin_alpha.ingest.embedded_metadata.store_files import replica_keys
from LiuXin_alpha.storage.api.storage_manager_api import ReplicaMode
from LiuXin_alpha.storage.api.storage_manager_api.models.asset_identity import (
    DigitalAssetMetadata,
)
from LiuXin_alpha.utils.image_tools.imghdr import identify

if TYPE_CHECKING:
    from collections.abc import Iterable

COVER_STORE_SETTING = "cover_store"
COVERS_BOOK_STORE = "book"
COVERS_DEFAULT_STORE = "default"
COVERS_OFF = "off"
COVER_ROLE = "cover"
_ORIGIN = "ingest.embedded_metadata"
_SHA256 = re.compile(r"[0-9a-f]{64}")
_MEDIA_TYPES = {
    "bmp": "image/bmp",
    "gif": "image/gif",
    "jpg": "image/jpeg",
    "png": "image/png",
    "svg": "image/svg+xml",
    "tiff": "image/tiff",
    "webp": "image/webp",
}
# PostgreSQL catalogues have none of these yet.
_IMAGE_TABLES = frozenset({"images", "image_work_links", "digital_asset_image_links"})


class CoverNotStored(Exception):
    """
    Say why one book's cover isn't saved. The book itself is still added.

    Example:
        >>> str(CoverNotStored("no Store can take it"))
        'no Store can take it'
    """


@dataclass(frozen=True, slots=True)
class StoredCover:
    """
    Describe a cover which a Store holds.

    Example:
        >>> StoredCover("ab", "jpg", 9, 2, "covers/ab.jpg").extension
        'jpg'


    :ivar sha256: Checksum of its bytes.
    :ivar extension: Image extension.
    :ivar size: Size in bytes.
    :ivar store_id: Row ID of the Store with the file.
    :ivar key: The file's key there.
    """

    sha256: str
    extension: str
    size: int
    store_id: int
    key: str


def cover_choice(settings: Mapping[str, Any]) -> str:
    """
    Read the setting, which is ``book`` when it is missing or blank.

    Example:
        >>> cover_choice({"cover_store": " Default "}), cover_choice({"cover_store": None})
        ('default', 'book')


    :param settings: The library's preferences.
    :return: A named choice in lower case, or a Store's name or UUID as written.
    """
    text = str(settings.get(COVER_STORE_SETTING) or "").strip()
    named = {COVERS_BOOK_STORE, COVERS_DEFAULT_STORE, COVERS_OFF}
    return text.casefold() if text.casefold() in named else text or COVERS_BOOK_STORE


def named_store(storage: Any, choice: str) -> UUID:
    """
    Find the Store which a setting names.

    Example:
        >>> named_store(library.storage, "Pictures")  # doctest: +SKIP


    :param storage: StorageManager with the library's Stores.
    :param choice: A Store's UUID, or its name in any case.
    :return: The Store's UUID.
    :raises CoverNotStored: If no Store, or more than one, has that name.
    """
    configurations = list(storage.iter_store_configurations())
    found = [
        item.store_uuid for item in configurations if str(item.store_uuid) == choice
    ] or [
        item.store_uuid
        for item in configurations
        if item.store_name.casefold() == choice.casefold()
    ]
    if len(found) != 1:
        problem = "more than one Store is" if found else "no Store is"
        raise CoverNotStored(f"{problem} called {choice!r}")
    return UUID(str(found[0]))


def plans_folder(database_path: str) -> Path:
    """
    Choose where a catalogue's plans are kept.

    Example:
        >>> plans_folder("/lib/books.sqlite").as_posix()
        '/lib/ingest-plans'


    :param database_path: Catalogue file path, or the address of one on a server.
    :return: A folder beside the file. A server's catalogue has one among LiuXin's settings,
        since there is nothing here to put it beside.
    """
    name = name_for_address(database_path)
    if name is not None:
        return configuration_paths().preferences / "ingest-plans" / name
    return Path(database_path).expanduser().parent / "ingest-plans"


def cover_folder(database_path: str) -> Path:
    """
    Choose where covers wait between a plan and its application.

    Example:
        >>> cover_folder("/lib/books.sqlite").as_posix()
        '/lib/ingest-plans/covers'


    :param database_path: Catalogue file path, or the address of one on a server.
    :return: A folder shared by all plans of the catalogue.
    """
    return plans_folder(database_path) / "covers"


class WaitingCovers:
    """
    Keep covers in a folder until their books are added.

    A name is always a checksum, so a plan can't point at any other file.

    Example:
        >>> WaitingCovers(tmp_path).keep(b"not an image") is None  # doctest: +SKIP
        True
    """

    def __init__(self, folder: Path) -> None:
        """
        Choose the folder, which is made when the first cover is kept.

        Example:
            >>> WaitingCovers(Path("covers")).folder.name
            'covers'


        :param folder: Where to keep covers.
        :return: None.
        """
        self.folder = folder
        self._added: set[str] = set()

    def keep(self, content: bytes) -> str | None:
        """
        Keep one cover, unless it isn't an image.

        Example:
            >>> sha256 = waiting.keep(jpeg_bytes)  # doctest: +SKIP


        :param content: The cover as its book holds it.
        :return: Its checksum, or None for bytes that aren't a known kind of image.
        """
        if image_extension(content) is None:
            return None
        sha256 = hashlib.sha256(content).hexdigest()
        target = self.folder / sha256
        if not target.exists():
            self.folder.mkdir(parents=True, exist_ok=True)
            partial = target.with_name(f"{sha256}.part")
            partial.write_bytes(content)
            partial.replace(target)
            self._added.add(sha256)
        return sha256

    def keep_only(self, wanted: Iterable[str]) -> None:
        """
        Delete covers kept by this object which no planned book uses.

        Covers that were already waiting belong to other plans, and stay.

        Example:
            >>> WaitingCovers(Path("covers")).keep_only([])


        :param wanted: Checksums which the plan refers to.
        :return: None.
        """
        for sha256 in self._added - set(wanted):
            self.drop(sha256)
        self._added &= set(wanted)

    def read(self, sha256: str) -> bytes:
        """
        Read a waiting cover and check that it is still the one planned.

        Example:
            >>> content = waiting.read(sha256)  # doctest: +SKIP


        :param sha256: Its checksum, from the plan.
        :return: Its bytes.
        :raises CoverNotStored: If it is gone or has changed.
        """
        if not _SHA256.fullmatch(sha256):
            raise CoverNotStored("the plan doesn't say which cover it is")
        try:
            content = (self.folder / sha256).read_bytes()
        except OSError as exc:
            raise CoverNotStored("it is no longer waiting beside the plan") from exc
        if hashlib.sha256(content).hexdigest() != sha256:
            raise CoverNotStored("it has changed since the plan")
        return content

    def drop(self, sha256: str) -> None:
        """
        Stop keeping a cover, once a Store has it.

        Example:
            >>> WaitingCovers(Path("covers")).drop("0" * 64)


        :param sha256: Its checksum.
        :return: None.
        """
        if _SHA256.fullmatch(sha256):
            (self.folder / sha256).unlink(missing_ok=True)


def image_extension(content: bytes) -> str | None:
    """
    Tell which kind of image some bytes are, whatever the book calls them.

    Example:
        >>> image_extension(b"plain text") is None
        True


    :param content: The start of the file at least.
    :return: Its usual extension, or None if it isn't a kind that covers use.
    """
    kind = str(identify(content)[0] or "")
    kind = {"jpeg": "jpg"}.get(kind, kind)
    return kind if kind in _MEDIA_TYPES else None


def book_cover(book: Mapping[str, Any]) -> tuple[Mapping[str, Any], Any] | None:
    """
    Choose a planned book's cover: the first one its formats have, best format first.

    Example:
        >>> plain, pictured = {"file": {"file_id": 1}}, {"file": {"file_id": 2}, "cover": {"bytes": 9}}
        >>> book_cover({"formats": [plain, pictured]})
        ({'bytes': 9}, 2)


    :param book: Planned book from the plan.
    :return: The cover's facts and the file ID of the format holding it, or None.
    """
    for facts in book.get("formats") or ():
        cover = facts.get("cover") if isinstance(facts, Mapping) else None
        if isinstance(cover, Mapping):
            return cover, dict(facts.get("file") or {}).get("file_id")
    return None


class CoverWriter:
    """
    Put covers in a Store and link them to their books.

    Example:
        >>> CoverWriter(storage, database, WaitingCovers(folder), "book")  # doctest: +SKIP
    """

    def __init__(
        self, storage: Any, database: Any, waiting: WaitingCovers, choice: str
    ) -> None:
        """
        Bind the Stores, the catalogue, the waiting covers and the setting.

        Example:
            >>> CoverWriter(None, None, WaitingCovers(Path("covers")), "off").enabled
            False


        :param storage: StorageManager which writes the files.
        :param database: Catalogue whose macros record images, on any open transaction.
        :param waiting: Covers kept by the plan.
        :param choice: Where covers go, from :func:`cover_choice`.
        :return: None.
        """
        self._storage = storage
        self._database = database
        self._waiting = waiting
        self._choice = choice

    @property
    def enabled(self) -> bool:
        """
        Tell whether covers are saved at all.

        Example:
            >>> CoverWriter(None, None, WaitingCovers(Path("covers")), "book").enabled
            True


        :return: False when the setting is ``off``.
        """
        return self._choice != COVERS_OFF

    def store(
        self, cover: Mapping[str, Any], *, title: str, book_store: UUID | None
    ) -> StoredCover:
        """
        Put one cover in its Store, unless the library already has a readable copy.

        Example:
            >>> stored = covers.store(facts["cover"], title="Emma", book_store=None)  # doctest: +SKIP


        :param cover: The cover's facts from the plan.
        :param title: The book's title, for the file's record.
        :param book_store: The Store with the book.
        :return: Where the cover is.
        :raises CoverNotStored: If its bytes are gone, or no Store or catalogue can take it.
        """
        if not _IMAGE_TABLES.issubset(self._database.get_tables()):
            raise CoverNotStored("this kind of catalogue can't record covers yet")
        sha256 = str(cover.get("sha256") or "")
        known = self._known(sha256)
        if known is not None:
            return known
        content = self._waiting.read(sha256)
        extension = image_extension(content)
        if extension is None:
            raise CoverNotStored("it isn't a known kind of image")
        store_ref = self._destination(book_store)
        try:
            result = self._storage.ingest_bytes(
                content,
                metadata=DigitalAssetMetadata(
                    name=f"{title} (cover).{extension}",
                    media_type=_MEDIA_TYPES[extension],
                ),
                preferred_store_ref=store_ref,
                verify=False,  # Storing it checks its digest already.
            )
        except Exception as exc:  # A Store may fail in many backend-specific ways.
            raise CoverNotStored(f"{type(exc).__name__}: {exc}"[:200]) from exc
        location = result.replica_record.location
        return StoredCover(
            sha256,
            extension,
            len(content),
            self._store_id(location.store_ref),
            str(location.key),
        )

    def link(self, cover: StoredCover, *, work_id: int, file_id: int | None) -> int:
        """
        Record a stored cover as an image, and link it to its Work and source file.

        Example:
            >>> image_id = covers.link(stored, work_id=7, file_id=3)  # doctest: +SKIP


        :param cover: The cover, from :meth:`store`.
        :param work_id: The book's Work.
        :param file_id: Digital Asset ID of the book file which held it, if known.
        :return: The image's row ID.
        """
        macros = self._database.macros
        place = {"image_store_id": cover.store_id, "image_storage_key": cover.key}
        rows = macros.get_rows("images", where=place)
        if rows:
            image_id = int(rows[0]["image_id"])
        else:
            name = cover.key.rpartition("/")[2]
            image_id = int(
                macros.insert_row(
                    "images",
                    {
                        **place,
                        "image_name": name,
                        "image_extension": cover.extension,
                        "image_mime_type": _MEDIA_TYPES[cover.extension],
                        "image_role": COVER_ROLE,
                        "image_media_category": "image",
                        "image_size_bytes": cover.size,
                        "image_hash_sha256": cover.sha256,
                    },
                )
            )
        self._link("image_work_link", image_id, "work_id", work_id)
        if file_id is not None:
            self._link(
                "digital_asset_image_link", image_id, "digital_asset_id", file_id
            )
        return image_id

    def finished(self, sha256: str) -> None:
        """
        Stop keeping a cover whose book has been added.

        Example:
            >>> CoverWriter(None, None, WaitingCovers(Path("covers")), "book").finished("")


        :param sha256: Its checksum.
        :return: None.
        """
        self._waiting.drop(sha256)

    def _link(self, prefix: str, image_id: int, column: str, other_id: int) -> None:
        """
        Link an image as a cover, after any others of its kind.

        The first column of each table's order is the one that may repeat: an image shared
        by many books, or a file with several images.

        Example:
            >>> covers._link("image_work_link", 3, "work_id", 7)  # doctest: +SKIP


        :param prefix: The link table's column prefix.
        :param image_id: The image.
        :param column: The other end's column, without the prefix.
        :param other_id: The other end.
        :return: None.
        """
        macros = self._database.macros
        ends = {f"{prefix}_image_id": image_id, f"{prefix}_{column}": other_id}
        typed = {f"{prefix}_type": COVER_ROLE}
        if macros.get_rows(f"{prefix}s", where={**ends, **typed}):
            return
        first = "image_id" if prefix.startswith("image_") else column
        owner = {f"{prefix}_{first}": ends[f"{prefix}_{first}"], **typed}
        priority = macros.aggregate_rows(f"{prefix}s", where=owner)["count"]
        # Links may have been deleted, so the count can be a place already taken.
        while macros.has_rows(
            f"{prefix}s", where={**owner, f"{prefix}_priority": priority}
        ):
            priority += 1
        macros.insert_row(
            f"{prefix}s",
            {
                **ends,
                **typed,
                f"{prefix}_priority": priority,
                f"{prefix}_source": _ORIGIN,
            },
        )

    def _known(self, sha256: str) -> StoredCover | None:
        """
        Find a cover which another book already has, if its file can still be read.

        Example:
            >>> covers._known("0" * 64) is None  # doctest: +SKIP
            True


        :param sha256: Its checksum.
        :return: Where it is, or None.
        """
        if not _SHA256.fullmatch(sha256):
            return None
        macros = self._database.macros
        images = macros.get_rows("images", where={"image_hash_sha256": sha256})
        if not images:
            return None
        assets = macros.get_rows(
            "digital_assets", where={"digital_asset_hash_sha256": sha256}
        )
        for image in images:
            store_id, key = image["image_store_id"], image["image_storage_key"]
            extension = str(image["image_extension"] or "")
            if store_id is None or not key or extension not in _MEDIA_TYPES:
                continue
            row = macros.get_row("stores", store_id, id_column="store_id")
            store_ref = None if row is None else UUID(str(row["store_uuid"]))
            if store_ref is not None and any(
                key in replica_keys(self._storage, asset["digital_asset_id"], store_ref)
                for asset in assets
            ):
                return StoredCover(
                    sha256,
                    extension,
                    int(image["image_size_bytes"] or 0),
                    int(store_id),
                    str(key),
                )
        return None

    def _destination(self, book_store: UUID | None) -> UUID:
        """
        Choose the Store for a new cover, as the setting says.

        Example:
            >>> covers._destination(book_store)  # doctest: +SKIP


        :param book_store: The Store with the book.
        :return: A Store which can be written to.
        :raises CoverNotStored: If the chosen Store is missing or read-only.
        """
        if self._choice not in {COVERS_BOOK_STORE, COVERS_DEFAULT_STORE}:
            chosen = named_store(self._storage, self._choice)
            if not self._writable(chosen):
                raise CoverNotStored(f"the Store {self._choice!r} is read-only")
            return chosen
        if (
            self._choice == COVERS_BOOK_STORE
            and book_store is not None
            and self._writable(book_store)
        ):
            return book_store
        try:
            default = UUID(str(self._storage.get_default_store_ref()))
        except Exception as exc:  # There may be no default, or it may be missing.
            raise CoverNotStored("there is no default Store") from exc
        if self._writable(default):
            return default
        if self._choice == COVERS_DEFAULT_STORE:
            raise CoverNotStored("the default Store is read-only")
        # The default is the first Store attached, which is often a read-only one.
        others = [
            ref
            for item in self._storage.iter_store_configurations()
            if self._writable(ref := UUID(str(item.store_uuid)))
        ]
        if len(others) == 1:
            return others[0]
        raise CoverNotStored(
            f"several Stores could take it; choose one with {COVER_STORE_SETTING}"
            if others
            else "every Store is read-only"
        )

    def _writable(self, store_ref: UUID) -> bool:
        """
        Tell whether a Store takes new files now.

        Example:
            >>> covers._writable(store_ref)  # doctest: +SKIP


        :param store_ref: The Store.
        :return: Whether its settings and its present state both allow writing.
        """
        try:
            settings = self._storage.get_store_configuration(store_ref)
            if settings.read_only or (
                ReplicaMode.ACTIVE not in settings.supported_replica_modes
            ):
                return False
            return bool(self._storage.get_store(store_ref).status().writable)
        except Exception:  # A Store that can't answer can't take a cover either.
            return False

    def _store_id(self, store_ref: Any) -> int:
        """
        Find a Store's row ID.

        Example:
            >>> covers._store_id(store_ref)  # doctest: +SKIP


        :param store_ref: The Store's UUID.
        :return: Its row ID.
        """
        rows = self._database.macros.get_rows(
            "stores", where={"store_uuid": str(store_ref)}
        )
        return int(rows[0]["store_id"])


__all__ = [
    "COVERS_BOOK_STORE",
    "COVERS_DEFAULT_STORE",
    "COVERS_OFF",
    "COVER_STORE_SETTING",
    "CoverNotStored",
    "CoverWriter",
    "StoredCover",
    "WaitingCovers",
    "book_cover",
    "cover_choice",
    "cover_folder",
    "image_extension",
    "named_store",
]
