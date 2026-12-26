"""Register files which were found elsewhere, from plain facts about them.

Finding files is slow and needs no catalogue; recording them is quick and does. A
scanner hands each file to a sink. The direct sink here writes through a database its
caller owns; Core's worker has another which sends the same facts to the owner.
"""

from __future__ import annotations

import mimetypes
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import asdict, dataclass, field
from pathlib import PurePosixPath
from typing import Any, Protocol

# Fields which record when a row was seen, and so are not themselves a change.
_VOLATILE = frozenset(
    (
        "file_acquired_timestamp_ep_k",
        "file_last_seen_timestamp_ep_k",
        "file_last_integrity_check_timestamp_ep_k",
        "file_modified_timestamp_ep_k",
    )
)


@dataclass(frozen=True)
class FoundFile:
    """
    Describe one file in a Store, without saying what the catalogue should do.

    Example:
        >>> FoundFile("a/book.epub", "https://example.test/a/book.epub").size
        0


    :ivar key: Address inside the Store.
    :ivar source: Full address or path, kept as provenance.
    :ivar size: Byte count, or zero when the source does not say.
    :ivar modified_ms: Source modification time in epoch milliseconds, if known.
    :ivar sha256: Lowercase SHA-256, if known.
    """

    key: str
    source: str = ""
    size: int = 0
    modified_ms: int | None = None
    sha256: str | None = None


@dataclass
class Registered:
    """
    Count what one batch did to the catalogue.

    Example:
        >>> Registered(inserted=2, linked=2).to_dict()["inserted"]
        2


    :ivar inserted: Files recorded for the first time.
    :ivar updated: Files whose recorded facts changed.
    :ivar unchanged: Files already recorded as found.
    :ivar linked: Links to the Store which were missing.
    :ivar assets: Digital Assets created, for a Store whose files are hashed.
    :ivar errors: One line for each file which could not be recorded.
    :ivar failed: Those files' keys, in the same order.
    """

    inserted: int = 0
    updated: int = 0
    unchanged: int = 0
    linked: int = 0
    assets: int = 0
    errors: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)

    @property
    def changed(self) -> bool:
        """
        Say whether the catalogue now differs.

        Example:
            >>> Registered(unchanged=3).changed
            False


        :return: Whether anything was added or altered.
        """
        return bool(self.inserted or self.updated or self.linked or self.assets)

    def refuse(self, found: FoundFile, reason: str) -> None:
        """
        Note a file which could not be recorded.

        Example:
            >>> done = Registered()
            >>> done.refuse(FoundFile("a.epub"), "a.epub: gone")
            >>> done.failed
            ['a.epub']


        :param found: File which was not recorded.
        :param reason: Line for the report.
        """
        self.errors.append(reason)
        self.failed.append(found.key)

    def to_dict(self) -> dict[str, Any]:
        """
        Project the counts for a JSON receipt.

        Example:
            >>> Registered().to_dict()["errors"]
            []


        :return: Field names mapped to plain values.
        """
        return asdict(self)


class ScanStopped(BaseException):
    """
    Leave a crawl whose files can no longer be recorded.

    Crawlers ignore ordinary errors from their callbacks, so an ``Exception`` would
    leave one running for hours with nowhere to put its results.

    Example:
        >>> issubclass(ScanStopped, Exception)
        False
    """


class FileSink(Protocol):
    """
    Receive files as a scanner finds them.

    Example:
        >>> sink.add(FoundFile("book.epub"))  # doctest: +SKIP
    """

    def add(self, found: FoundFile) -> None:
        """Take one file; it is recorded now or with a later one."""

    def tick(self) -> None:
        """Notice cancellation, and record waiting files if they have waited long."""

    def flush(self) -> None:
        """Record every waiting file before returning."""


class BatchingSink:
    """
    Group files into bounded batches and record each through one call.

    Example:
        >>> done = []
        >>> sink = BatchingSink(lambda files: done.append(len(files)) or Registered(), lambda counts: None, size=2)
        >>> for name in "abc":
        ...     sink.add(FoundFile(name))
        >>> sink.flush()
        >>> done
        [2, 1]


    :param record: Records one batch, atomically, and counts what it did.
    :param counted: Receives each batch's counts after it is recorded.
    :param size: Most files in one batch.
    :param max_bytes: Most content one batch may describe, so that large files are
        recorded soon after they are hashed; None sets no limit.
    :param wait_s: Longest time a file waits during a slow scan; None waits for a
        full batch, so that repeating an unchanged scan repeats its batches.
    :param check: Raises when the scan should stop.
    """

    def __init__(
        self,
        record: Callable[[tuple[FoundFile, ...]], Registered],
        counted: Callable[[Registered], None],
        *,
        size: int = 1,
        max_bytes: int | None = None,
        wait_s: float | None = None,
        check: Callable[[], None] = lambda: None,
    ) -> None:
        self._record = record
        self._counted = counted
        self._size = size
        self._max_bytes = max_bytes
        self._wait_s = wait_s
        self._check = check
        self._waiting: list[FoundFile] = []
        self._since = 0.0
        self._checked = 0.0

    def add(self, found: FoundFile) -> None:
        """
        Take one file, recording the batch it completes.

        Example:
            >>> sink.add(FoundFile("book.epub"))  # doctest: +SKIP


        :param found: File to record.
        """
        if not self._waiting:
            self._since = time.monotonic()
        self._waiting.append(found)
        if len(self._waiting) >= self._size or (
            self._max_bytes is not None
            and sum(waiting.size for waiting in self._waiting) >= self._max_bytes
        ):
            self.flush()
        else:
            self.tick()

    def tick(self) -> None:
        """
        Notice cancellation, at most twice a second, and record files which have waited.

        Example:
            >>> sink.tick()  # doctest: +SKIP


        :raises Exception: Whatever ``check`` raises to stop the scan.
        """
        now = time.monotonic()
        if now - self._checked >= 0.5:
            self._checked = now
            self._check()
        if (
            self._waiting
            and self._wait_s is not None
            and now - self._since >= self._wait_s
        ):
            self.flush()

    def flush(self) -> None:
        """
        Record every waiting file.

        Example:
            >>> sink.flush()  # doctest: +SKIP


        :raises Exception: Whatever recording raises; none of this batch was kept.
        """
        if self._waiting:
            batch, self._waiting = tuple(self._waiting), []
            self._counted(self._record(batch))


class CrawlSink:
    """
    Carry a sink's failures out through a crawler which ignores callback errors.

    Example:
        >>> def refuse(files):
        ...     raise RuntimeError("Core has gone")
        >>> try:
        ...     CrawlSink(BatchingSink(refuse, print)).add(FoundFile("book.epub"))
        ... except ScanStopped as stopped:
        ...     print(stopped.__cause__)
        Core has gone


    :param sink: Sink which does the work.
    """

    def __init__(self, sink: FileSink) -> None:
        self._sink = sink

    def _call(self, act: Callable[[], None]) -> None:
        try:
            act()
        except Exception as error:
            raise ScanStopped from error

    def add(self, found: FoundFile) -> None:
        """Take one file, or stop the crawl."""
        self._call(lambda: self._sink.add(found))

    def tick(self) -> None:
        """Notice cancellation, or stop the crawl."""
        self._call(self._sink.tick)

    def flush(self) -> None:
        """Record waiting files, or stop the crawl."""
        self._call(self._sink.flush)


def file_row(
    found: FoundFile, *, store_id: int, now_ms: int, source_label: str
) -> dict[str, object]:
    """
    Describe a found file as a ``files`` row.

    Example:
        >>> row = file_row(FoundFile("a/b.epub", size=3), store_id=1, now_ms=0, source_label="crawl")
        >>> row["file_base_name"], row["file_extension"], row["file_integrity_status"]
        ('b', 'epub', 'unchecked')


    :param found: File to describe.
    :param store_id: Store row which holds it.
    :param now_ms: Time to record it as seen, in epoch milliseconds.
    :param source_label: Provenance label.
    :return: Every column this knows, including those with nothing to say.
    """
    path = PurePosixPath(found.key or PurePosixPath(found.source).name)
    return {
        "file_store_id": store_id,
        "file_storage_key": found.key,
        "file_name": path.name,
        "file_base_name": path.stem,
        "file_extension": path.suffix.lower().lstrip("."),
        "file_mime_type": mimetypes.guess_type(path.name)[0],
        "file_role": "primary",
        "file_media_category": "ebook",
        "file_size_bytes": found.size,
        "file_hash_sha256": found.sha256,
        "file_integrity_status": "ok" if found.sha256 else "unchecked",
        "file_last_seen_timestamp_ep_k": now_ms,
        "file_last_integrity_check_timestamp_ep_k": now_ms if found.sha256 else None,
        "file_acquired_timestamp_ep_k": now_ms,
        "file_source": source_label,
        "file_original_name": path.name,
        "file_original_path": found.source,
        "file_processed": 0,
        "file_modified_timestamp_ep_k": now_ms,
        "file_source_created_datestamp_ep_k": None,
        "file_source_modified_datestamp_ep_k": found.modified_ms,
    }


def _link_file(database: Any, link_columns: set[str], file_id: int, store_id: int) -> bool:
    """Add the Store link a file lacks, where the schema has such links."""
    link = {
        "file_store_link_file_id": file_id,
        "file_store_link_store_id": store_id,
        "file_store_link_priority": 0,
        "file_store_link_type": "primary",
    }
    identity = ("file_store_link_file_id", "file_store_link_store_id")
    if not link_columns.issuperset(identity) or database.macros.get_rows(
        "file_store_links", where={column: link[column] for column in identity}
    ):
        return False
    database.macros.insert_row(
        "file_store_links",
        {column: value for column, value in link.items() if column in link_columns},
    )
    return True


def register_files(
    database: Any,
    files: Iterable[FoundFile],
    *,
    store_id: int,
    source_label: str,
    attach_store_links: bool = True,
) -> Registered:
    """
    Record found files as ``files`` rows, in one transaction.

    A file already recorded at its key is updated only when something about it, other
    than when it was seen, has changed; a fact the source no longer gives is kept. One
    file which cannot be recorded is reported and leaves the others in place.

    Example:
        >>> register_files(database, [FoundFile("a.epub")], store_id=1, source_label="crawl").inserted  # doctest: +SKIP
        1


    :param database: Database whose current transaction, if any, this joins.
    :param files: Files found in one Store.
    :param store_id: Store row which holds them.
    :param source_label: Provenance label.
    :param attach_store_links: Whether to add missing file-to-Store links.
    :return: What the batch did.
    """
    macros = database.macros
    columns = set(database.get_column_headings("files"))
    link_columns = (
        set(database.get_column_headings("file_store_links"))
        if attach_store_links and "file_store_links" in database.get_tables()
        else set()
    )
    done = Registered()
    now_ms = int(time.time() * 1000)
    with macros.transaction():
        for found in files:
            row = {
                column: value
                for column, value in file_row(
                    found, store_id=store_id, now_ms=now_ms, source_label=source_label
                ).items()
                if column in columns and value is not None
            }
            try:
                with macros.transaction():
                    linked, change = _register_file(
                        macros, database, row, store_id, link_columns
                    )
            except Exception as error:
                done.refuse(found, f"{found.source or found.key} :: {error!r}")
                continue
            done.linked += linked
            setattr(done, change, getattr(done, change) + 1)
    return done


def _register_file(
    macros: Any,
    database: Any,
    row: Mapping[str, object],
    store_id: int,
    link_columns: set[str],
) -> tuple[bool, str]:
    """Insert or update one row and its link; name which count it belongs to."""
    known = macros.get_rows(
        "files",
        where={key: row[key] for key in ("file_store_id", "file_storage_key")},
        order_by=("file_id",),
    )
    if not known:
        file_id = int(macros.insert_row("files", dict(row)))
        change = "inserted"
    else:
        current = known[-1]
        file_id = int(current["file_id"])
        differing = {c: v for c, v in row.items() if current[c] != v}
        change = "updated" if differing.keys() - _VOLATILE else "unchanged"
        if change == "updated":
            macros.update_row("files", file_id, differing)
    return _link_file(database, link_columns, file_id, store_id), change


__all__ = [
    "BatchingSink",
    "CrawlSink",
    "FileSink",
    "FoundFile",
    "Registered",
    "ScanStopped",
    "file_row",
    "register_files",
]
