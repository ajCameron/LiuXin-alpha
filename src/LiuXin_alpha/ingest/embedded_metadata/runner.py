"""
Run a metadata ingest dry run over one Store and write its plan as JSON.

The caller supplies an open database, Library and Catalog; this module only
reads from them. Tags the catalogue already knows are offered to the readers,
so keyword splitting can recognise them. The plan file is the one thing written,
apart from an optional run log of each file read, how long it took and what the
readers logged while reading it.
"""

from __future__ import annotations

import json
import re
import time
from collections.abc import Callable, Collection, Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from LiuXin_alpha.ingest.embedded_metadata.covers import (
    WaitingCovers,
    book_cover,
    plans_folder,
)
from LiuXin_alpha.ingest.embedded_metadata.models import (
    ROLE_METADATA_SOURCE,
    FileFacts,
    FileFailure,
    FileSkip,
    IngestFile,
    MetadataIngestPlan,
)
from LiuXin_alpha.ingest.embedded_metadata.planning import plan_books
from LiuXin_alpha.ingest.embedded_metadata.reading import (
    DEFAULT_MAX_BYTES,
    read_file,
    select_files,
)
from LiuXin_alpha.ingest.embedded_metadata.run_log import (
    RunLog,
    captured_logger,
    noting_stop,
)
from LiuXin_alpha.ingest.embedded_metadata.sidecars import (
    REASON_METADATA_SIDECAR,
    calibre_library_roots,
)
from LiuXin_alpha.ingest.embedded_metadata.store_files import store_file_rows

_STORE_COLUMNS = (
    "store_id",
    "store_uuid",
    "store_name",
    "store_kind",
    "store_root_uri",
)
# The file readers log each failure with a traceback; the plan already records
# every failure, so a large run would otherwise bury its progress lines. The
# run log keeps them instead, against the file being read.
_READER_LOGGER = "LiuXin_alpha-default-log"
_STREAM_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")
SAMPLE_SIZE = 10

Progress = Callable[[int, int], None]


def plan_store_metadata(
    *,
    database: Any,
    library: Any,
    catalog: Any,
    store_id: int,
    extensions: Collection[str] | None = None,
    limit: int | None = None,
    max_bytes: int = DEFAULT_MAX_BYTES,
    progress: Progress | None = None,
    quiet_readers: bool = True,
    after_folder: str | None = None,
    first_index: int = 1,
    log: RunLog | None = None,
    covers: WaitingCovers | None = None,
) -> MetadataIngestPlan:
    """
    Read every unattached file in a Store and plan the books it would add.

    With ``after_folder`` and ``limit``, one call plans one batch of whole
    folders; the plan's ``last_folder`` is where the next batch starts after.
    With ``log``, each file's outcome and read time is logged as it finishes,
    with whatever the readers logged while reading it.

    Example:
        >>> plan = plan_store_metadata(database=db, library=lib, catalog=cat, store_id=1)  # doctest: +SKIP
        >>> plan.summary()["books"]  # doctest: +SKIP
        12


    :param database: Open database supporting ``get_row_from_id`` and ``macros.get_rows``.
    :param library: Library whose ``get_store`` opens the Store by UUID and whose
        ``storage`` lists its Replicas.
    :param catalog: Catalog used for read-only matching.
    :param store_id: ``stores.store_id`` of the Store to read.
    :param extensions: Optional extensions to read; None reads every readable one.
    :param limit: Optional number of files after which no new folder is started.
    :param max_bytes: Largest file to read.
    :param progress: Optional callback receiving files done and files chosen.
    :param quiet_readers: Whether to keep the readers' own logs off the console
        while reading; with ``log`` they are kept there instead.
    :param after_folder: Optional folder to start after; an empty string is the top folder.
    :param first_index: Index of the first planned book.
    :param log: Optional run log for each file read.
    :param covers: Where to keep each planned book's cover until the plan is applied;
        None when the library doesn't save covers.
    :return: The plan, including skipped counts and per-file failures.
    :raises ValueError: If the Store does not exist.
    """
    from LiuXin_alpha.metadata.file_sources import (
        get_metadata,
        known_metadata_file_types,
    )
    from LiuXin_alpha.metadata.file_sources.keywords import using_known_tags

    store_row = _store_row(database, store_id)
    store_ref = UUID(str(store_row["store_uuid"]))
    store = library.get_store(store_ref)
    rows = list(store_file_rows(database, library.storage, store_ref))
    calibre_roots = calibre_library_roots(
        str(row.get("file_storage_key") or "") for row in rows
    )
    files, skipped = select_files(
        rows,
        readable=set(known_metadata_file_types()),
        extensions=extensions,
        limit=limit,
        after_folder=after_folder,
    )
    plan = MetadataIngestPlan(
        store=store_row,
        skipped=skipped,
        after_folder=after_folder,
        last_folder=files[-1].folder if files else None,
    )
    facts: list[FileFacts] = []
    current: dict[str, Any] = {}
    started = time.perf_counter()
    if log is not None:
        log.write(
            "plan_started",
            store_id=store_row["store_id"],
            files=len(files),
            after_folder=after_folder,
            skipped=dict(skipped),
        )
    with (
        noting_stop(log, "plan_stopped", lambda: {"after_file": current}),
        using_known_tags(lambda: _known_tags(catalog)),
        captured_logger(
            _READER_LOGGER, log, quiet=quiet_readers, context=lambda: current
        ),
    ):
        for position, file in enumerate(files, start=1):
            current = {"file_id": file.file_id, "key": file.storage_key}
            began = time.perf_counter()
            outcome = read_file(
                store.open_file,
                file,
                reader=get_metadata,
                max_bytes=max_bytes,
                calibre_roots=calibre_roots,
                keep_cover=None if covers is None else covers.keep,
            )
            if log is not None:
                log.write(
                    "file_read", **_read_fields(outcome, time.perf_counter() - began)
                )
            if isinstance(outcome, FileFacts):
                facts.append(outcome)
            elif isinstance(outcome, FileSkip):
                plan.skipped[outcome.reason] = plan.skipped.get(outcome.reason, 0) + 1
            else:
                plan.failures.append(outcome)
            if progress is not None:
                progress(position, len(files))
        facts = _without_orphan_sources(facts, plan.skipped)
        plan.files_read = len(facts)
        reading_done = time.perf_counter()
        plan.books = plan_books(catalog, facts, start=first_index)
        if covers is not None:
            chosen = [book_cover(book.to_dict()) for book in plan.books]
            covers.keep_only(str(found[0].get("sha256")) for found in chosen if found)
    if log is not None:
        log.write(
            "plan_finished",
            read_seconds=_seconds(reading_done - started),
            match_seconds=_seconds(time.perf_counter() - reading_done),
            summary=plan.summary(),
        )
    return plan


def _read_fields(
    outcome: FileFacts | FileSkip | FileFailure, seconds: float
) -> dict[str, Any]:
    """
    Describe one file's read for the run log.

    Example:
        >>> _read_fields(FileSkip(IngestFile(4, "a/notes.opf", "opf", 10), "metadata_sidecar"), 0.00123)
        {'file_id': 4, 'key': 'a/notes.opf', 'extension': 'opf', 'size_bytes': 10, 'seconds': 0.0012, 'outcome': 'skipped', 'reason': 'metadata_sidecar'}


    :param outcome: What reading the file gave.
    :param seconds: How long the read took.
    :return: The file, the time, the outcome and its details.
    """
    file: IngestFile = outcome.file
    fields: dict[str, Any] = {
        "file_id": file.file_id,
        "key": file.storage_key,
        "extension": file.extension,
        "size_bytes": file.size_bytes,
        "seconds": _seconds(seconds),
    }
    if isinstance(outcome, FileSkip):
        fields.update(outcome="skipped", reason=outcome.reason)
    elif isinstance(outcome, FileFailure):
        fields.update(outcome="failed", stage=outcome.stage, error=outcome.error)
    else:
        fields.update(outcome="read", title=outcome.title, notes=list(outcome.notes))
        if outcome.damage is not None:
            fields["damage"] = outcome.damage
        if outcome.role is not None:
            fields["role"] = outcome.role
    return fields


def _seconds(value: float) -> float:
    """
    Round a duration for the run log.

    Example:
        >>> _seconds(0.123456)
        0.1235


    :param value: Seconds.
    :return: Seconds to a tenth of a millisecond.
    """
    return round(value, 4)


def _without_orphan_sources(
    facts: list[FileFacts], skipped: dict[str, int]
) -> list[FileFacts]:
    """
    Drop metadata sources whose folder has no book file read, counting them as skipped.

    A calibre ``metadata.opf`` describes the book beside it; with no readable
    format in its folder there is nothing to describe.

    Example:
        >>> from LiuXin_alpha.ingest.embedded_metadata.models import IngestFile
        >>> skipped = {}
        >>> source = FileFacts(IngestFile(1, "a/metadata.opf", "opf"), title="A", role="metadata_source")
        >>> _without_orphan_sources([source], skipped), skipped
        ([], {'metadata_sidecar': 1})


    :param facts: Facts read in this run.
    :param skipped: The plan's skip counts, updated in place.
    :return: The facts without orphaned metadata sources.
    """
    folders = {item.file.folder for item in facts if item.role != ROLE_METADATA_SOURCE}
    kept = []
    for item in facts:
        if item.role == ROLE_METADATA_SOURCE and item.file.folder not in folders:
            skipped[REASON_METADATA_SIDECAR] = (
                skipped.get(REASON_METADATA_SIDECAR, 0) + 1
            )
            continue
        kept.append(item)
    return kept


def write_plan(plan: MetadataIngestPlan, path: Path) -> Path:
    """
    Write a plan as indented JSON, creating the folder if needed.

    Example:
        >>> write_plan(MetadataIngestPlan(store={}), tmp_path / "plan.json")  # doctest: +SKIP


    :param plan: Plan to write.
    :param path: Destination file.
    :return: The resolved path written.
    """
    target = Path(path).expanduser()
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(
        json.dumps(plan.to_dict(), ensure_ascii=False, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    return target.resolve()


def default_plan_path(
    database_path: str, store_id: int, *, now: datetime | None = None
) -> Path:
    """
    Choose a plan file beside the catalogue, named for the Store and time.

    Example:
        >>> from datetime import datetime, timezone
        >>> default_plan_path("/lib/books.sqlite", 3, now=datetime(2026, 11, 27, 18, 0, tzinfo=timezone.utc)).as_posix()
        '/lib/ingest-plans/metadata-plan-store-3-20261127T180000Z.json'


    :param database_path: Catalogue file path, or the address of one on a server.
    :param store_id: Store the plan covers.
    :param now: Time used in the name; defaults to the current UTC time.
    :return: Path in the catalogue's folder of plans; see ``plans_folder``.
    """
    moment = (now or datetime.now(UTC)).astimezone(UTC)
    name = f"metadata-plan-store-{store_id}-{moment:%Y%m%dT%H%M%SZ}.json"
    return plans_folder(database_path) / name


def stream_batch_path(database_path: str, stream: str, batch: int) -> Path:
    """
    Choose a stream batch's plan file, in the stream's folder beside the catalogue.

    Example:
        >>> stream_batch_path("/lib/books.sqlite", "metadata-stream-store-3-20261128T020000Z", 7).as_posix()
        '/lib/ingest-plans/metadata-stream-store-3-20261128T020000Z/batch-0007.json'


    :param database_path: Catalogue file path, or the address of one on a server.
    :param stream: Stream name, one path segment.
    :param batch: One-based batch number.
    :return: Path of the batch's plan.
    :raises ValueError: If the name is not a plain file name or the batch is below 1.
    """
    if not _STREAM_NAME.fullmatch(stream):
        raise ValueError(f"Not a stream name: {stream!r}")
    if batch < 1:
        raise ValueError("A stream batch number must be >= 1.")
    folder = plans_folder(database_path) / stream
    return folder / f"batch-{batch:04d}.json"


def plan_result(
    plan: MetadataIngestPlan, report_path: Path, *, run_log_path: Path | None = None
) -> dict[str, Any]:
    """
    Build the compact job result: summary, plan path, folders covered and a small sample.

    Example:
        >>> sorted(plan_result(MetadataIngestPlan(store={}), Path("p.json")))
        ['books_sample', 'dry_run', 'failures_sample', 'last_folder', 'report_path', 'run_log_path', 'store', 'summary']


    :param plan: Completed plan.
    :param report_path: Where the full plan was written.
    :param run_log_path: Where the run log was written, if there is one.
    :return: JSON-ready mapping small enough for a job result.
    """
    return {
        "run_log_path": None if run_log_path is None else str(run_log_path),
        "dry_run": True,
        "store": dict(plan.store),
        "last_folder": plan.last_folder,
        "summary": plan.summary(),
        "report_path": str(report_path),
        "books_sample": [_book_line(book) for book in plan.books[:SAMPLE_SIZE]],
        "failures_sample": [
            failure.to_dict() for failure in plan.failures[:SAMPLE_SIZE]
        ],
    }


def _book_line(book: Any) -> dict[str, Any]:
    """
    Summarise a planned book for the job result.

    Example:
        >>> from LiuXin_alpha.ingest.embedded_metadata.models import FileFacts, IngestFile, PlannedBook
        >>> _book_line(PlannedBook(1, (FileFacts(IngestFile(1, "a.epub", "epub"), title="A"),)))["formats"]
        ['epub']


    :param book: Planned book.
    :return: Index, title, author names, formats, Work decision and flags.
    """
    return {
        "index": book.index,
        "title": book.title,
        "authors": [item.value for item in book.authors],
        "formats": [facts.file.extension for facts in book.files],
        "work_decision": book.work_check.decision,
        "flags": list(book.flags),
    }


def _store_row(database: Any, store_id: int) -> dict[str, Any]:
    """
    Load the Store's identifying columns.

    Example:
        >>> _store_row(db, 1)["store_kind"]  # doctest: +SKIP
        'on_disk_existing_unmanaged_drive'


    :param database: Open database.
    :param store_id: Store id.
    :return: Id, UUID, name, kind and root URI.
    :raises ValueError: If no such Store exists.
    """
    row = database.get_row_from_id("stores", int(store_id))
    if row is None:
        raise ValueError(f"No store found for id {store_id}.")
    return _columns(row, _STORE_COLUMNS)


def _columns(row: Any, names: tuple[str, ...]) -> dict[str, Any]:
    """
    Copy named columns out of a database row facade.

    Example:
        >>> _columns({"a": 1, "b": 2}, ("a",))
        {'a': 1}


    :param row: Row supporting item access.
    :param names: Columns to copy.
    :return: Plain mapping of those columns.
    """
    return {name: row[name] for name in names}


def _known_tags(catalog: Any) -> list[str]:
    """
    List every tag name in the catalogue, for keyword splitting.

    Example:
        >>> _known_tags(catalog)  # doctest: +SKIP
        ['Gothic', 'Science fiction']


    :param catalog: Catalog exposing ``tags.iter_rows``.
    :return: Non-empty tag names.
    """
    names = []
    for row in catalog.tags.iter_rows():
        value = row.get("tag") if isinstance(row, Mapping) else None
        if value:
            names.append(str(value))
    return names


__all__ = [
    "SAMPLE_SIZE",
    "default_plan_path",
    "plan_result",
    "plan_store_metadata",
    "stream_batch_path",
    "write_plan",
]
