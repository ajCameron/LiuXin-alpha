"""
Discover ingest extensions and submit disk or HTML ingestion workflows through Core's job manager.

Submitted requests carry a path-backed database identity rather than the live
runtime. File scanning, network access, persistence, and their recovery policies
belong to the worker; these adapters do not execute ingestion synchronously or
validate that submitted paths/URLs are reachable.
"""

from __future__ import annotations

import json
import re
from typing import TYPE_CHECKING, Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.payloads import boolean
from LiuXin_alpha.core.program_services.payloads import (
    _database_path,
    _database_type,
    _job_submit,
    _mapping,
    _optional_int,
    _payload,
    _required_int,
    _required_text,
    _text_list,
)

if TYPE_CHECKING:
    from LiuXin_alpha.core.commands import CoreCommand
    from LiuXin_alpha.core.queries import CoreQuery
    from LiuXin_alpha.core.runtime import CoreRuntime
    from LiuXin_alpha.ingest.embedded_metadata import CoverWriter

# A stream's name becomes one folder under ``ingest-plans``.
_STREAM_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}")


def ingest_formats(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """
    Report ebook extensions and metadata-file types known to the imported registries.

    Ebook extensions are stringified, lowercased, stripped of leading dots,
    deduplicated, and sorted. Metadata types are sorted as supplied by their registry.
    The lists describe known types rather than proving installed plugin readiness.

    Example:
        >>> formats = ingest_formats(runtime, query)  # doctest: +SKIP


    :param runtime: Unused runtime; discovery reads module-level format registries.
    :param query: Unused query envelope; no input file is opened for detection.
    :return: ebook_extensions and metadata_extensions lists.
    """
    del runtime, query
    from LiuXin_alpha.file_formats import BOOK_EXTENSIONS
    from LiuXin_alpha.metadata.file_sources import known_metadata_file_types

    return {
        "ebook_extensions": sorted(
            {str(item).lower().lstrip(".") for item in BOOK_EXTENSIONS}
        ),
        "metadata_extensions": sorted(known_metadata_file_types()),
    }


def ingest_disk_start(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Submit disk ingestion, with optional guided folder choices, using the current database identity.

    A missing/None ebook_extensions field passes None; other values use ordered,
    stripped text-list normalization. store_name passes through unchanged. Hashing,
    Store linking, and storage-manager refresh default True; following symlinks
    defaults False, with all switches requiring boolean values.
    A falsey source_label selects on_disk_unmanaged_import. No scan is run here.

    Example:
        >>> receipt = ingest_disk_start(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying database path/type and job submission.
    :param command: Command with disk_path and optional store_name, ebook_extensions, source_label, compute_hash, follow_symlinks, attach_store_links, refresh_storage_manager, and shared job fields.
    :return: Submission receipt for run_ingest_disk_job, with ingest disk as the fallback label.
    """
    payload = _payload(command)
    kwargs = {
        "database_path": _database_path(runtime),
        "db_type": _database_type(runtime),
        "disk_path": _required_text(payload, "disk_path"),
        "store_name": payload.get("store_name"),
        "ebook_extensions": (
            _text_list(payload, "ebook_extensions")
            if payload.get("ebook_extensions") is not None
            else None
        ),
        "source_label": str(payload.get("source_label") or "on_disk_unmanaged_import"),
        "sync_id": command.command_id,
        "compute_hash": boolean(payload, "compute_hash", True),
        "follow_symlinks": boolean(payload, "follow_symlinks", False),
        "attach_store_links": boolean(payload, "attach_store_links", True),
        "refresh_storage_manager": boolean(payload, "refresh_storage_manager", True),
    }
    if payload.get("folder_options") is not None:
        kwargs["folder_options"] = _mapping(payload, "folder_options")
    return _job_submit(
        runtime,
        payload,
        function_name="run_ingest_disk_job",
        kwargs=kwargs,
        default_label="ingest disk",
    )


def ingest_metadata_plan_start(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Submit a read-only plan of the books a Store's unattached files would add.

    The job reads each file's embedded metadata through its Store, matches it
    against the catalogue and writes the plan as JSON; it creates no records.
    Without ``report_path`` the plan goes to an ``ingest-plans`` folder beside
    the catalogue; a stream's batch goes to ``ingest-plans/<stream>/``. A stream
    plans one batch of whole folders after ``after_folder``, numbering its books
    from ``first_index``. Store existence and file readability are checked by
    the job.

    Example:
        >>> receipt = ingest_metadata_plan_start(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying a path-backed database identity and job manager.
    :param command: Command with store_id and optional extensions, limit, max_file_mb, report_path, progress_output, after_folder, first_index, stream and batch, plus shared job fields.
    :return: run_ingest_metadata_plan_job submission receipt.
    :raises CoreDispatchError: If store_id, limit, max_file_mb, first_index or batch is not a positive integer, stream is not a plain name, or no database path is available.
    """
    payload = _payload(command)
    store_id = _required_int(payload, "store_id")
    if store_id < 1:
        raise CoreDispatchError("`store_id` must be >= 1.")
    max_file_mb = _optional_int(payload, "max_file_mb", minimum=1)
    report_path = str(payload.get("report_path") or "").strip() or None
    after_folder = payload.get("after_folder")
    stream = str(payload.get("stream") or "").strip() or None
    if stream is not None and not _STREAM_NAME.fullmatch(stream):
        raise CoreDispatchError(
            "`stream` must be a plain name of letters, digits, dots, dashes or underscores."
        )
    kwargs = {
        "database_path": _database_path(runtime),
        "db_type": _database_type(runtime),
        "store_id": store_id,
        "extensions": (
            _text_list(payload, "extensions")
            if payload.get("extensions") is not None
            else None
        ),
        "limit": _optional_int(payload, "limit", minimum=1),
        "max_bytes": None if max_file_mb is None else max_file_mb * 1024 * 1024,
        "report_path": report_path,
        "progress_output": bool(payload.get("progress_output", True)),
        "after_folder": None if after_folder is None else str(after_folder),
        "first_index": _optional_int(payload, "first_index", minimum=1) or 1,
        "stream": stream,
        "batch": _optional_int(payload, "batch", minimum=1),
    }
    return _job_submit(
        runtime,
        payload,
        function_name="run_ingest_metadata_plan_job",
        kwargs=kwargs,
        default_label=f"ingest metadata plan store {store_id}",
    )


def ingest_metadata_apply(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Write a reviewed metadata plan into the catalogue, one book per transaction.

    This runs in the Core process, which owns the cache: each book is one
    metadata batch that rolls back on failure and reconciles once. Every planned
    decision is re-checked first; books whose files or reused names changed are
    skipped and reported. The full report goes beside the plan unless report_path
    is given, and a ``.log.jsonl`` run log beside the report records each book
    as its transaction finishes. With books_in_result the result also lists
    every book, as a stream shows them.

    Example:
        >>> result = ingest_metadata_apply(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying the metadata API, Catalog and database.
    :param command: Command with plan_path and optional store_id, limit, report_path and books_in_result.
    :return: Summary, report and log paths, and samples of created and problem books, plus every book when asked.
    :raises CoreDispatchError: If the plan cannot be read, is for another Store, or limit is not a positive integer.
    """
    from pathlib import Path

    from LiuXin_alpha.ingest.embedded_metadata import (
        PlanError,
        RunLog,
        apply_plan,
        apply_result,
        default_report_path,
        load_plan,
        log_path_for,
        write_report,
    )

    payload = _payload(command)
    plan_path = _required_text(payload, "plan_path")
    store_id = _optional_int(payload, "store_id", minimum=1)
    limit = _optional_int(payload, "limit", minimum=1)
    report_path = str(payload.get("report_path") or "").strip() or None
    try:
        plan = load_plan(plan_path)
    except PlanError as exc:
        raise CoreDispatchError(str(exc)) from exc
    planned_store = int(plan["store"]["store_id"])
    if store_id is not None and planned_store != store_id:
        raise CoreDispatchError(
            f"The plan is for Store {planned_store}, not Store {store_id}."
        )
    offset = _optional_int(payload, "book_offset", minimum=0) or 0
    count = _optional_int(payload, "book_count", minimum=1)
    total = len(plan["books"])
    if offset > total:
        raise CoreDispatchError("book_offset exceeds the plan length")
    import hashlib
    import json

    digest = hashlib.sha256(json.dumps(plan, sort_keys=True).encode()).hexdigest()
    expected = payload.get("expected_plan_digest")
    if expected is not None and expected != digest:
        raise CoreDispatchError("The metadata plan changed during application")
    stop = total if count is None else min(total, offset + count)
    plan = {**plan, "books": plan["books"][offset:stop]}
    services = runtime.services
    storage = _ingest_storage(runtime)
    target = Path(report_path) if report_path else default_report_path(plan_path)
    with RunLog(log_path_for(target)) as log:
        report = apply_plan(
            plan,
            metadata=services.metadata,
            catalog=services.catalog,
            database=runtime.database,
            storage=storage,
            covers=cover_writer(runtime, storage),
            plan_path=str(Path(plan_path).expanduser().resolve()),
            limit=limit,
            log=log,
        )
    result = apply_result(
        report,
        write_report(report, target),
        include_books=bool(payload.get("books_in_result", False)),
        run_log_path=log.path,
    )

    result.update(
        next_book_offset=stop,
        plan_total_books=total,
        plan_complete=stop == total,
        plan_digest=digest,
    )
    return result


def cover_writer(runtime: CoreRuntime, storage: Any) -> CoverWriter:
    """
    Save covers where this library's ``cover_store`` setting says.

    Example:
        >>> covers = cover_writer(runtime, runtime.library.storage)  # doctest: +SKIP


    :param runtime: Runtime with the library's settings and catalogue.
    :param storage: StorageManager which writes the files.
    :return: A writer for one application of a plan.
    """
    from LiuXin_alpha.ingest.embedded_metadata import (
        CoverWriter,
        WaitingCovers,
        cover_choice,
        cover_folder,
    )

    return CoverWriter(
        storage,
        runtime.database,
        WaitingCovers(cover_folder(_database_path(runtime))),
        cover_choice(runtime.services.library_preferences),
    )


def ingest_folder_refresh(runtime: CoreRuntime, command: CoreCommand) -> dict[str, Any]:
    """
    Reconcile committed worker writes before the live UI uses them.

    :param runtime: Runtime whose caches and storage registry follow the worker.
    :param command: Command with an optional store_uuid to resolve.
    :return: Reconciliation receipt, with store_id when a Store was requested.
    """
    payload = _payload(command)
    result = runtime.services.reconcile({})
    store_uuid = payload.get("store_uuid")
    if store_uuid:
        rows = runtime.database.search("stores", "store_uuid", str(store_uuid))
        if len(rows) != 1:
            raise CoreDispatchError("Imported source store could not be resolved")
        result["store_id"] = int(rows[0]["store_id"])
        storage = _ingest_storage(runtime)
        storage.load_from_database(
            runtime.database, clear_existing=False, startup=False
        )
    return result


def _ingest_storage(runtime: CoreRuntime) -> Any:
    """
    Return the StorageManager for an apply, loading the catalogue's Stores on first need.

    A surface may open Core without storage for a faster start (the terminal
    does unless given ``--enable-storage-manager``). The apply step still has
    to read each file's Replicas and link Items to Assets, so it loads the
    configured Stores into a manager the database owns and closes. Later
    applies in the same Core reuse it. No Store is started.

    Example:
        >>> storage = _ingest_storage(runtime)  # doctest: +SKIP


    :param runtime: Runtime whose library may have been opened without storage.
    :return: The library's StorageManager, or the database's once loaded.
    :raises CoreDispatchError: If the Stores cannot be loaded.
    """
    try:
        return runtime.library.storage
    except RuntimeError:
        pass
    database: Any = runtime.database
    storage = getattr(database, "storage", None)
    if storage is not None:
        return storage
    bootstrap = getattr(database, "bootstrap_storage_manager", None)
    if bootstrap is None:
        raise CoreDispatchError(
            "Applying a plan needs the catalogue's Stores, and this Core has no storage manager."
        )
    try:
        bootstrap(startup_on_add=False, strict=True)
    except Exception as exc:
        raise CoreDispatchError(
            f"Applying a plan needs the catalogue's Stores, which could not be loaded: {exc}"
        ) from exc
    return database.storage


def ingest_remote_html_start(
    runtime: CoreRuntime,
    command: CoreCommand,
) -> dict[str, Any]:
    """
    Submit a native-HTML or wget-HTML ingestion job after normalizing its provider name.

    Kind is stripped, lowercased, and has hyphens replaced by underscores; only
    native_html and wget_html are accepted. Options must be a Mapping, with provider
    validation deferred to the worker. No URL fetch or connectivity probe runs here.

    Example:
        >>> receipt = ingest_remote_html_start(runtime, command)  # doctest: +SKIP


    :param runtime: Runtime supplying a path-backed database identity and job manager.
    :param command: Command with kind, required Mapping options, and shared job submission fields.
    :return: run_ingest_remote_html_job submission receipt with the normalized kind in the fallback label.
    :raises CoreDispatchError: If kind/options validation fails or a database path is unavailable.
    """
    payload = _payload(command)
    kind = _required_text(payload, "kind").lower().replace("-", "_")
    if kind not in {"wget_html", "native_html"}:
        raise CoreDispatchError("`kind` must be `wget_html` or `native_html`.")
    kwargs = {
        "database_path": _database_path(runtime),
        "db_type": _database_type(runtime),
        "kind": kind,
        "options": _mapping(payload, "options"),
        "sync_id": command.command_id,
    }
    return _job_submit(
        runtime,
        payload,
        function_name="run_ingest_remote_html_job",
        kwargs=kwargs,
        default_label=f"ingest {kind}",
    )


def ingest_web_start(runtime: CoreRuntime, command: CoreCommand) -> dict[str, Any]:
    """Validate a bounded web registration/acquisition request and submit its managed job.

    :param runtime: Runtime supplying a path-backed catalogue identity and job manager.
    :param command: Command with validated options or a saved resume UUID, plus shared job controls.
    :return: Managed-job submission receipt; the completed result contains the web run UUID.
    :raises ValueError: Invalid web controls or resume UUID.
    :raises CoreDispatchError: Resume replacements or unavailable catalogue/job services.
    """
    from uuid import UUID

    from LiuXin_alpha.ingest.web.models import WebIngestOptions

    payload = _payload(command)
    resume = payload.get("resume")
    if resume:
        resume = str(UUID(str(resume)))
        if payload.get("options"):
            raise CoreDispatchError(
                "resume replays saved web options; do not supply replacements"
            )
        options = None
    else:
        options = WebIngestOptions.from_mapping(_mapping(payload, "options")).to_dict()
    return _job_submit(
        runtime,
        payload,
        function_name="run_ingest_web_job",
        kwargs={
            "database_path": _database_path(runtime),
            "db_type": _database_type(runtime),
            "options": options,
            "resume": resume,
            "request_id": command.command_id,
        },
        default_label="web ingest",
    )


def ingest_web_files(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Read remote observations and their last capture receipts without network requests.

    :param runtime: Runtime supplying the catalogue; no storage backend is probed.
    :param query: Query containing the root_url whose recorded candidates are requested.
    :return: Normalized root, observed files with historical last_capture evidence, and saved run summaries.
    :raises ValueError: The source URL fails web option validation.
    """
    from LiuXin_alpha.ingest.web.models import WebIngestOptions
    from LiuXin_alpha.ingest.web.repository import WebIngestRepository

    payload = _payload(query)
    root = WebIngestOptions(root_url=_required_text(payload, "root_url")).root_url
    repository = WebIngestRepository(runtime.database, create=False)
    rows = repository.files(root)
    return {
        "root_url": root,
        "runs": [
            {
                "run_id": run["web_ingest_run_id"],
                "status": run["web_ingest_run_status"],
                "started": run["web_ingest_run_started"],
                "lease_until": run["web_ingest_run_lease_until"],
            }
            for run in repository.runs(root)
        ],
        "files": [
            {
                "remote_file_id": row["remote_file_id"],
                "url": row["remote_file_url"],
                "referrer": row["remote_file_referrer"],
                "first_seen": row["remote_file_first_seen"],
                "last_seen": row["remote_file_last_seen"],
                "last_capture": json.loads(row["remote_file_latest_capture_json"])
                if row["remote_file_latest_capture_json"]
                else None,
            }
            for row in rows
        ],
    }


def ingest_web_status(runtime: CoreRuntime, query: CoreQuery) -> dict[str, Any]:
    """Inspect a saved web run and its object states, including interrupted attempts.

    :param runtime: Runtime supplying the catalogue for read-only workflow inspection.
    :param query: Query containing a saved web run_id UUID, distinct from the managed-job ID.
    :return: Saved options, lease, byte counters, last report and per-file capture states.
    :raises ValueError: The UUID is malformed or no matching web run exists.
    """
    from uuid import UUID

    from LiuXin_alpha.ingest.web.repository import WebIngestRepository

    run_id = str(UUID(_required_text(_payload(query), "run_id")))
    repository = WebIngestRepository(runtime.database, create=False)
    saved = repository.run(run_id)
    rows = repository.items(run_id)
    return {
        "run_id": run_id,
        "status": saved["web_ingest_run_status"],
        "lease_until": saved["web_ingest_run_lease_until"],
        "received_bytes": saved["web_ingest_run_bytes_received"],
        "discovery_complete": bool(saved["web_ingest_run_discovery_complete"]),
        "options": json.loads(saved["web_ingest_run_options_json"]),
        "report": json.loads(saved["web_ingest_run_report_json"])
        if saved["web_ingest_run_report_json"]
        else None,
        "items": [
            {
                "remote_file_id": row["web_ingest_item_remote_file_id"],
                "state": row["web_ingest_item_state"],
                "error": row["web_ingest_item_error"],
                "receipt": json.loads(row["web_ingest_item_receipt_json"]),
            }
            for row in rows
        ],
    }
