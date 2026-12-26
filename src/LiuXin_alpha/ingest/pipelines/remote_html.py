"""
Register discovered remote addresses as catalogue files and optional Store links.

Discovery owns URL validation and crawl completeness. This pipeline classifies
suffixes and writes metadata without fetching ebook bytes, checking hashes, or
removing files absent from a crawl. Each successful write may survive a later
file, callback, or discovery failure; no all-run transaction is introduced here.
"""

from __future__ import annotations

import pathlib
import time

from typing import Callable, Iterable, Optional
from urllib.parse import parse_qs, unquote, urlparse

from LiuXin_alpha.constants.file_extensions import BOOK_EXTENSIONS
from LiuXin_alpha.databases.row import Row
from LiuXin_alpha.errors import InputIntegrityError
from LiuXin_alpha.ingest.models import RemoteHtmlRegistrationReport
from LiuXin_alpha.storage.reconcile.file_registration import (
    BatchingSink,
    CrawlSink,
    FileSink,
    FoundFile,
    Registered,
    ScanStopped,
    register_files,
)


ProgressCallback = Callable[[str, RemoteHtmlRegistrationReport, dict[str, object]], None]
_HTML_LIKE_EXTENSIONS = {"htm", "html", "htmlz", "xhtm", "xhtml"}


def _now_ep_ms() -> int:
    """
    Read Unix wall time in truncated milliseconds for registration timestamps.

    Example:
        >>> isinstance(_now_ep_ms(), int)
        True


    :return: Current epoch milliseconds, without a monotonicity guarantee.
    """
    return int(time.time() * 1000)


def _normalize_ebook_extensions(ebook_extensions: Optional[Iterable[str]]) -> set[str]:
    """
    Collect lowercase suffixes with leading dots removed from nonblank entries.

    Whitespace is tested but not stripped from retained entries. A bare string
    is iterated character by character; dotted-only entries can produce ''.

    Example:
        >>> _normalize_ebook_extensions(['.EPUB', 'mobi', '']) == {'epub', 'mobi'}
        True


    :param ebook_extensions: Suffix iterable, or None to use BOOK_EXTENSIONS.
    :return: Deduplicated normalized suffix strings used for exact membership.
    """
    if ebook_extensions is None:
        ebook_extensions = BOOK_EXTENSIONS
    return {str(x).lower().lstrip(".") for x in ebook_extensions if str(x).strip()}


def _storage_key_from_store_url(*, store_url: str, file_url: str) -> str:
    """
    Remove a matching textual root prefix to derive a registration key.

    This is lexical stripping, not URL parsing or scope validation. After the
    slash-boundary attempt, any matching root prefix is removed, even from a
    sibling path. Unmatched targets remain absolute except when the root is empty.

    Example:
        >>> _storage_key_from_store_url(store_url='https://example.test/books/', file_url='https://example.test/books/a.epub')
        'a.epub'


    :param store_url: Root text stripped of outer whitespace, with special colon handling.
    :param file_url: Candidate text stripped of outer whitespace before prefix removal.
    :return: Derived key or unmatched target; no normalization or containment check.
    """
    root = str(store_url).strip()
    target = str(file_url).strip()
    if not root:
        return target.lstrip("/")
    if root.endswith(":"):
        if target.startswith(root):
            return target[len(root) :].lstrip("/")
        return target
    rooted = root.rstrip("/") + "/"
    if target.startswith(rooted):
        return target[len(rooted) :]
    if target.startswith(root):
        return target[len(root) :].lstrip("/")
    return target


def _guess_remote_url_extension(candidate_url: str) -> str:
    """
    Choose the last nonempty suffix found in the decoded path and query values.

    Query values override path suffixes in parse_qs key/value iteration order.
    Values are unquoted again after query parsing. This observation heuristic
    differs from registration, which uses the raw storage key's POSIX suffix.

    Example:
        >>> _guess_remote_url_extension('https://example.test/download.php?name=book.EPUB')
        'epub'


    :param candidate_url: URL text, with falsey values treated as empty.
    :return: Lowercase suffix without its dot, or '' when no suffix is found.
    """
    parsed = urlparse(str(candidate_url or "").strip())
    suffixes: list[str] = []

    path_text = unquote(parsed.path or "")
    path_ext = pathlib.PurePosixPath(path_text).suffix.lower().lstrip(".")
    if path_ext:
        suffixes.append(path_ext)

    query_values = parse_qs(parsed.query or "", keep_blank_values=True)
    for values in query_values.values():
        for raw_value in values:
            value_text = unquote(str(raw_value or ""))
            value_ext = pathlib.PurePosixPath(value_text).suffix.lower().lstrip(".")
            if value_ext:
                suffixes.append(value_ext)

    if not suffixes:
        return ""
    return suffixes[-1]


def _table_columns(db, table_name: str) -> set[str]:
    """
    Materialize the database's column headings as a set.

    Example:
        >>> columns = _table_columns(database, 'files')  # doctest: +SKIP


    :param db: Database adapter exposing get_column_headings.
    :param table_name: Table passed unchanged to the adapter.
    :return: New heading set; adapter failures propagate.
    """
    return set(db.get_column_headings(table_name))


def _ensure_schema_support(db) -> tuple[set[str], set[str], set[str], set[str]]:
    """
    Require minimal Store/file identity columns and inspect optional link columns.

    Require stores.store_root_uri plus files.file_store_id/file_storage_key.
    Do not migrate tables or validate every optional link column used later;
    an incomplete link schema may still fail during the initial link lookup.

    Example:
        >>> tables, stores, files, links = _ensure_schema_support(database)  # doctest: +SKIP


    :param db: Database exposing table and column metadata.
    :return: Table names, Store columns, file columns, and optional association columns.
    :raises InputIntegrityError: A required table or minimal identity column is missing.
    """
    tables = set(db.get_tables())
    required_tables = {"stores", "files"}
    missing_tables = sorted(required_tables - tables)
    if missing_tables:
        raise InputIntegrityError(
            "Database schema missing required tables for unmanaged ingestion: {}".format(", ".join(missing_tables))
        )

    store_columns = _table_columns(db, "stores")
    file_columns = _table_columns(db, "files")
    link_columns = _table_columns(db, "file_store_links") if "file_store_links" in tables else set()

    required_store_columns = {"store_root_uri"}
    required_file_columns = {"file_store_id", "file_storage_key"}
    missing_store_cols = sorted(required_store_columns - store_columns)
    missing_file_cols = sorted(required_file_columns - file_columns)
    if missing_store_cols or missing_file_cols:
        err_chunks = []
        if missing_store_cols:
            err_chunks.append("stores missing columns: {}".format(", ".join(missing_store_cols)))
        if missing_file_cols:
            err_chunks.append("files missing columns: {}".format(", ".join(missing_file_cols)))
        raise InputIntegrityError("; ".join(err_chunks))

    return tables, store_columns, file_columns, link_columns


def _emit_progress(
    progress_callback: Optional[ProgressCallback],
    *,
    event: str,
    report: RemoteHtmlRegistrationReport,
    details: Optional[dict[str, object]] = None,
) -> None:
    """
    Deliver a synchronous progress event while swallowing ordinary consumer errors.

    Pass the original mutable report and a shallow copy of details. Consumer
    mutations to the report survive even if the consumer subsequently raises.
    BaseException cancellation propagates; details and diagnostics are not scrubbed.

    Example:
        >>> report = RemoteHtmlRegistrationReport(7, 'https://example.test/', 'Books')
        >>> _emit_progress(None, event='scan', report=report)


    :param progress_callback: Event consumer, or None to do nothing.
    :param event: Event name stringified inside the guarded callback invocation.
    :param report: Shared registration report observed at the time of delivery.
    :param details: Optional mapping copied before delivery, defaulting to an empty dict.
    :return: None after delivery, an absent consumer, or a caught Exception.
    """
    if progress_callback is None:
        return
    try:
        progress_callback(str(event), report, dict(details or {}))
    except Exception:
        return


def _count_into(report: RemoteHtmlRegistrationReport) -> Callable[[Registered], None]:
    """
    Add each recorded batch to a crawl's running report.

    Example:
        >>> report = RemoteHtmlRegistrationReport(7, 'https://example.test/', 'Books')
        >>> _count_into(report)(Registered(inserted=2))
        >>> report.inserted_files
        2


    :param report: Report shared with progress consumers.
    :return: Function taking a batch's counts.
    """

    def counted(done: Registered) -> None:
        """Add one batch's counts and errors."""
        report.inserted_files += done.inserted
        report.updated_files += done.updated
        report.unchanged_files += done.unchanged
        report.linked_files += done.linked
        report.errors.extend(done.errors)

    return counted


def discover_html_store_files(
    report: RemoteHtmlRegistrationReport,
    *,
    discovery_source,
    mode: str,
    make_sink: Callable[[Callable[[Registered], None]], FileSink],
    ebook_extensions: Optional[Iterable[str]],
    incremental_db_writes: bool,
    progress_callback: Optional[ProgressCallback],
) -> RemoteHtmlRegistrationReport:
    """
    Crawl a site and hand each ebook-suffixed address to a sink, using no catalogue.

    Incremental mode trusts discovery to invoke its accepted-URL callback and ignores
    the returned list; deferred mode processes that list after success. A file the
    sink reports as unrecordable becomes a report error. A sink which fails altogether,
    or a cancelled job, stops the crawl with that error.

    Example:
        >>> discover_html_store_files(report, discovery_source=source, mode='wget', make_sink=make_sink, ebook_extensions=None, incremental_db_writes=True, progress_callback=None)  # doctest: +SKIP


    :param report: Report naming the Store, filled in as the crawl proceeds.
    :param discovery_source: Object implementing the callback-based discover_urls contract.
    :param mode: Caller-selected label included in lifecycle and crawl-log progress details.
    :param make_sink: Builds the sink, given where to send each batch's counts.
    :param ebook_extensions: Accepted suffixes, or None for BOOK_EXTENSIONS; matched exactly after normalization.
    :param incremental_db_writes: Whether files are recorded from discovery callbacks or after its returned list.
    :param progress_callback: Optional event/report/details observer; ordinary failures are swallowed.
    :return: The same report, finished.
    """
    store_url, store_id = report.store_root_uri, report.store_row_id
    _emit_progress(
        progress_callback,
        event="start",
        report=report,
        details={"mode": mode, "store_id": store_id, "store_root_uri": store_url},
    )
    sink = CrawlSink(make_sink(_count_into(report)))
    ebook_exts = _normalize_ebook_extensions(ebook_extensions)

    def _on_crawl_log_line(raw_line: str) -> None:
        """
        Forward a nonblank stripped crawler diagnostic with the enclosing mode label.

        Example:
            >>> _on_crawl_log_line('queued book.epub')  # doctest: +SKIP


        :param raw_line: Diagnostic coerced to text, treating falsey values as empty.
        :return: None after optional best-effort crawl-log delivery.
        """
        sink.tick()
        line = str(raw_line or "").strip()
        if not line:
            return
        _emit_progress(
            progress_callback,
            event="crawl-log",
            report=report,
            details={"line": line, "mode": mode},
        )

    def _on_crawl_observation(details: dict[str, object]) -> None:
        """
        Count a crawler observation and publish its inferred suffix classification.

        Ignore empty URLs. Book-like counts include rejected URLs and can overlap
        HTML counts. The callback does no deduplication; observation and actual
        registration suffix rules differ. Missing/blank reasons become 'unknown'.

        Example:
            >>> _on_crawl_observation({'url': 'https://example.test/a.epub', 'accepted': True})  # doctest: +SKIP


        :param details: Crawler mapping with url and optional accepted/reason fields.
        :return: None after counter mutation and best-effort observation delivery.
        """
        sink.tick()
        candidate_url = str(details.get("url", "") or "").strip()
        if not candidate_url:
            return
        accepted = bool(details.get("accepted", False))
        reason = str(details.get("reason", "") or "").strip() or "unknown"
        extension = _guess_remote_url_extension(candidate_url)
        html_like = extension in _HTML_LIKE_EXTENSIONS
        book_like = extension in ebook_exts

        report.crawler_urls_observed += 1
        if html_like:
            report.crawler_html_seen += 1
            if not accepted:
                report.crawler_html_rejected += 1
        if book_like:
            report.crawler_book_like_found += 1
        if not accepted:
            report.crawler_rejection_counts[reason] = int(report.crawler_rejection_counts.get(reason, 0)) + 1

        _emit_progress(
            progress_callback,
            event="crawl-observation",
            report=report,
            details={
                "url": candidate_url,
                "accepted": accepted,
                "reason": reason,
                "extension": extension,
                "html_like": html_like,
                "book_like": book_like,
            },
        )

    def _process_discovered_url(crawled_url: str) -> None:
        """
        Count and classify one address, then hand an ebook to the sink.

        Use the raw derived key's suffix, without decoding query/path text or
        checking URL scope. Duplicate candidates still increment counters and
        reach the sink again.

        Example:
            >>> _process_discovered_url('https://example.test/books/a.epub')  # doctest: +SKIP


        :param crawled_url: Accepted address stringified/stripped, or '<unknown>' if blank.
        :return: None after a skip, successful scan, or reported per-file Exception.
        """
        marker = str(crawled_url or "").strip() or "<unknown>"
        report.scanned_files += 1
        try:
            storage_key = _storage_key_from_store_url(store_url=store_url, file_url=marker)
            ext = pathlib.PurePosixPath(storage_key).suffix.lower().lstrip(".")
            if ext not in ebook_exts:
                report.skipped_non_ebook_files += 1
                _emit_progress(
                    progress_callback,
                    event="scan",
                    report=report,
                    details={"path": storage_key, "is_ebook": False},
                )
                return

            report.ebook_candidates += 1
        except Exception as exc:
            report.errors.append("{} :: {}".format(marker, repr(exc)))
            _emit_progress(
                progress_callback,
                event="error",
                report=report,
                details={"path": marker, "error": repr(exc)},
            )
        else:
            sink.add(FoundFile(storage_key, marker))
            _emit_progress(
                progress_callback,
                event="scan",
                report=report,
                details={"path": storage_key, "is_ebook": True},
            )

    try:
        if incremental_db_writes:
            discovery_source.discover_urls(
                force=False,
                log_line_callback=_on_crawl_log_line,
                discovered_url_callback=_process_discovered_url,
                observed_url_callback=_on_crawl_observation,
            )
        else:
            crawled_urls = discovery_source.discover_urls(
                force=False,
                log_line_callback=_on_crawl_log_line,
                observed_url_callback=_on_crawl_observation,
            )
            for crawled_url in crawled_urls:
                _process_discovered_url(crawled_url)
        sink.flush()
    except ScanStopped as stopped:
        assert stopped.__cause__ is not None
        raise stopped.__cause__ from None

    report.finished_timestamp_ep_k = _now_ep_ms()
    _emit_progress(
        progress_callback,
        event="done",
        report=report,
        details={"mode": mode, "store_id": store_id, "store_root_uri": store_url},
    )
    return report


def ingest_html_discovery_store_files(
    db,
    *,
    store_row: Row,
    store_url: str,
    store_name_value: str,
    discovery_source,
    mode: str,
    ebook_extensions: Optional[Iterable[str]],
    source_label: str,
    attach_store_links: bool,
    refresh_storage_manager: bool,
    incremental_db_writes: bool,
    progress_callback: Optional[ProgressCallback],
) -> RemoteHtmlRegistrationReport:
    """
    Register accepted discovery addresses using suffix selection and per-file writes.

    Validate minimal schema, then crawl with ``discover_html_store_files`` and write
    each file, with its link, in its own transaction. The last existing duplicate key
    wins, and undiscovered rows are kept.

    File/link Exceptions become report errors while later candidates continue. Setup/discovery
    errors propagate without a finished report or done event. Ordinary progress
    callback errors are ignored. Consumers receive the live mutable report.
    A native crawler may itself handle fetch errors and return an empty list;
    an error-free report therefore does not prove a complete remote inventory.

    Optional manager bootstrap uses clear_existing=True. Its return value is
    ignored, but an Exception is appended to report.errors. Earlier metadata
    writes survive a failed refresh. No ebook bytes or remote stat are fetched
    here, and retained addresses/error messages are not generically redacted.

    Example:
        >>> report = ingest_html_discovery_store_files(database, store_row=store_row, store_url=source.url, store_name_value='Remote books', discovery_source=source, mode='native_html', ebook_extensions={'epub'}, source_label='crawl', attach_store_links=True, refresh_storage_manager=False, incremental_db_writes=True, progress_callback=None)  # doctest: +SKIP


    :param db: Caller-owned database for file/link lookups, writes, and optional refresh.
    :param store_row: Existing Store Row supplying its row_id or store_id field.
    :param store_url: Root used for lexical key derivation and report/event metadata.
    :param store_name_value: Display value stringified into the report.
    :param discovery_source: Object implementing discover_urls with the callback keywords.
    :param mode: Diagnostic label passed to events; it does not select a crawler.
    :param ebook_extensions: Accepted key suffixes, or None for BOOK_EXTENSIONS.
    :param source_label: Provenance text written to supported file_source columns.
    :param attach_store_links: Whether to inspect and insert optional Store associations.
    :param refresh_storage_manager: Attempt bootstrap after discovery if the attribute exists.
    :param incremental_db_writes: Write from discovery callbacks instead of its returned list.
    :param progress_callback: Optional synchronous event/report/details consumer.
    :return: Mutable counters/errors with a finish timestamp after normal finalization.
    :raises InputIntegrityError: The minimal Store/file schema is absent.
    """
    _ensure_schema_support(db)
    store_id = int(store_row.row_id if store_row.row_id is not None else store_row["store_id"])
    report = discover_html_store_files(
        RemoteHtmlRegistrationReport(
            store_row_id=store_id,
            store_root_uri=str(store_url),
            store_name=str(store_name_value),
        ),
        discovery_source=discovery_source,
        mode=mode,
        make_sink=lambda counted: BatchingSink(
            lambda files: register_files(
                db,
                files,
                store_id=store_id,
                source_label=source_label,
                attach_store_links=attach_store_links,
            ),
            counted,
        ),
        ebook_extensions=ebook_extensions,
        incremental_db_writes=incremental_db_writes,
        progress_callback=progress_callback,
    )

    if refresh_storage_manager and hasattr(db, "bootstrap_storage_manager"):
        try:
            db.bootstrap_storage_manager(clear_existing=True)
        except Exception as exc:
            report.errors.append("storage_manager_bootstrap_failed :: {!r}".format(exc))

    return report


__all__ = ["discover_html_store_files", "ingest_html_discovery_store_files"]
