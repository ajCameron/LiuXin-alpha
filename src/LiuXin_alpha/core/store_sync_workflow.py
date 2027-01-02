"""Scan a Store: find its files in a worker, record them through the owner.

``sync store``, ``ingest disk`` and remote HTML ingest all scan this way. Each captures
its options in its own form, which ``SCANS`` puts into one.

Walking, hashing and crawling take minutes or hours and use no catalogue. The worker
sends what it found as small batches of plain facts. The owner checks the job's claim,
takes the Store and its settings from the captured job rather than from the worker, and
records each batch, with a receipt, in one transaction which it publishes before replying.

Without an owner to send to, the same scan records through a library opened for the job.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass
from inspect import signature
from pathlib import PurePosixPath
from typing import Any, Protocol
from uuid import UUID, uuid4

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.worker_gateway import (
    MAX_BATCH_BYTES,
    WorkerClaim,
    WorkerGateway,
    canonical,
    capability_reason,
    check_run,
    decode_claim,
    digest,
    require_capability,
    run_context,
    short_text,
    step_storage,
)
from LiuXin_alpha.storage.reconcile.file_registration import (
    BatchingSink,
    FileSink,
    FoundFile,
    Registered,
)

BEGIN_ROUTE = "workers.store-sync.begin"
RECORD_ROUTE = "workers.store-sync.record"
MODES = ("local", "rclone", "wget", "native")

# One batch holds Core's lock while it is written: a tenth to a fifth of a second for
# this many new files, and much less for files already known.
MAX_FILES = 10
MAX_FACT_BYTES = 8 * 1024
MAX_HASHED_BYTES = 1024**3
MAX_WAIT_S = 2.0

Counted = Callable[[Registered], None]
MakeSink = Callable[[Counted], FileSink]


@dataclass(frozen=True)
class SyncedStore:
    """Name the Store a scan is filling, as the catalogue knows it."""

    store_uuid: str
    store_name: str
    store_id: int | None = None


@dataclass(frozen=True)
class FoundFilesBatch:
    """Some files of one Store, keyed so that repeating the same scan is recognised.

    The identity includes the facts: a repeated scan of a changed Store may group its
    files differently, and that is new information rather than a conflicting retry.
    """

    sync_id: str
    position: int
    store: dict[str, Any]
    files: list[dict[str, Any]]

    @property
    def batch_id(self) -> str:
        return "worker-batch:" + digest([self.sync_id, self.position, self.files])


class SyncCatalogue(Protocol):
    """Where a scan declares its Store and records its files."""

    def begin(self, rate: float | None) -> SyncedStore:
        """Find or declare the Store, with the crawl rate the worker resolved."""

    def record(self, files: tuple[FoundFile, ...]) -> Registered:
        """Record some of its files, all in one transaction."""


# --- the jobs which scan ---------------------------------------------------------------


def disk_scan(options: Mapping[str, Any]) -> dict[str, Any]:
    """Read ``ingest disk`` options as a scan of a local Store."""
    return {**options, "mode": "local", "store_root_uri": options["disk_path"]}


def html_scan(options: Mapping[str, Any]) -> dict[str, Any]:
    """Read remote HTML ingest options as a crawl, with that kind's own defaults."""
    from LiuXin_alpha.library.library import Library

    kind = str(options["kind"]).strip().lower().replace("-", "_")
    method = {
        "wget_html": Library.register_wget_html_store,
        "native_html": Library.register_native_html_store,
    }.get(kind)
    if method is None:
        raise ValueError(f"Unsupported remote HTML ingest kind: {options['kind']!r}")
    bound = signature(method).bind(None, **options["options"])
    bound.apply_defaults()
    chosen = bound.arguments
    crawl = (
        "timeout_s",
        "recurse",
        "max_depth",
        "no_parent",
        "span_hosts",
        "respect_robots",
        "user_agent",
    )
    return {
        "mode": kind.removesuffix("_html"),
        "store_root_uri": chosen["remote_url"],
        "store_kind": f"{kind}_readonly",
        **{
            name: chosen[name]
            for name in (
                "store_name",
                "source_label",
                "ebook_extensions",
                "attach_store_links",
                "max_http_requests_per_hour",
            )
        },
        **{f"crawler_{name}": chosen[name] for name in crawl},
        "crawler_incremental_db_writes": True,
        "wget_args": tuple(chosen.get("wget_args") or ()),
        "wget_no_verbose": chosen.get("no_verbose", True),
        "backend_options": {
            name: chosen[name]
            for name in ("wget_exe", "max_html_bytes")
            if name in chosen
        },
        "sync_id": options["sync_id"],
    }


def source_scan(options: Mapping[str, Any]) -> dict[str, Any] | None:
    """Read ``storage.source.register`` options as a scan, if that kind of source needs one."""
    from LiuXin_alpha.library.library import Library

    payload = options["payload"]
    kind = str(payload.get("kind") or "").strip().lower().replace("-", "_")
    chosen = payload.get("options")
    request = {"sync_id": options.get("request_id")}
    if not isinstance(chosen, Mapping):
        return None
    if kind in ("wget_html", "native_html"):
        scan = html_scan({"kind": kind, "options": chosen, **request})
    elif kind == "unmanaged_disk":
        bound = signature(Library.register_unmanaged_disk).bind(None, **chosen)
        bound.apply_defaults()
        scan = disk_scan({**bound.arguments, **request})
        del scan["self"]
    elif kind == "rclone_http":
        bound = signature(Library.register_rclone_http_store).bind(None, **chosen)
        bound.apply_defaults()
        scan = _rclone_scan(bound.arguments) | request
    else:
        return None
    return {**scan, "source_kind": kind}


def _rclone_scan(given: Mapping[str, Any]) -> dict[str, Any]:
    """Read ``Library.register_rclone_http_store`` arguments as a scan."""
    names = (
        "store_name",
        "source_label",
        "ebook_extensions",
        "capture_hashes",
        "attach_store_links",
        "max_http_requests_per_hour",
    )
    tuning = (
        "apply_rclone_tpslimit",
        "rclone_tpslimit_burst",
        "enforce_global_rate_limit",
        "rclone_exe",
        "timeout_s",
    )
    return {
        "mode": "rclone",
        "store_root_uri": given["remote_url"],
        "store_kind": "rclone_http_readonly",
        "rclone_args": tuple(given["rclone_args"] or ()),
        **{name: given[name] for name in names},
        "backend_options": {name: given[name] for name in tuning},
    }


def _registered_source(options: Mapping[str, Any]) -> Mapping[str, Any]:
    """Read a long operation's options as a scan, refusing one which doesn't scan."""
    registers = options.get("operation") == "storage.source.register"
    scan = source_scan(options) if registers else None
    if scan is None:
        raise CoreDispatchError("This job scans nothing")
    return scan


SCANS: dict[str, Callable[[Mapping[str, Any]], Mapping[str, Any]]] = {
    "run_sync_store_job": lambda options: options,
    "run_ingest_disk_job": disk_scan,
    "run_ingest_remote_html_job": html_scan,
    "run_application_operation_job": _registered_source,
}


# --- what is done to the catalogue, by whoever owns it --------------------------------


def sync_mode(options: Mapping[str, Any]) -> str:
    mode = str(options.get("mode") or "").strip().lower()
    if mode not in MODES:
        raise ValueError(f"Unknown sync mode: {options.get('mode')!r}")
    return mode


def _remote_settings(options: Mapping[str, Any], rate: float | None) -> dict[str, Any]:
    """Select the settings this kind of remote Store keeps."""
    settings = {
        "remote_url": options["store_root_uri"],
        "store_name": options["store_name"],
        "max_http_requests_per_hour": rate,
    }
    mode = sync_mode(options)
    if mode == "rclone":
        return {
            **settings,
            "rclone_args": options["rclone_args"],
            **options.get("backend_options", {}),
        }
    settings |= {
        "timeout_s": options["crawler_timeout_s"],
        "recurse": options["crawler_recurse"],
        "max_depth": options["crawler_max_depth"],
        "no_parent": options["crawler_no_parent"],
        "span_hosts": options["crawler_span_hosts"],
        "respect_robots": options["crawler_respect_robots"],
        "user_agent": options["crawler_user_agent"],
        **options.get("backend_options", {}),
    }
    if mode == "wget":
        settings |= {
            "wget_args": options["wget_args"],
            "no_verbose": options["wget_no_verbose"],
        }
    return settings


def declare_store(
    database: Any,
    storage: Callable[[], Any],
    options: Mapping[str, Any],
    rate: float | None,
) -> SyncedStore:
    """Find the captured Store or declare it. Repeating this changes nothing."""
    mode = sync_mode(options)
    if mode == "local":
        from LiuXin_alpha.ingest.native_disk import declare_disk_store, disk_root

        root = disk_root(options["store_root_uri"])
        store_ref, name = declare_disk_store(storage(), root, options["store_name"])
        return SyncedStore(str(store_ref), name)
    if "files" not in database.get_tables():
        # PostgreSQL catalogues have none. Say so before a crawl, not after it.
        raise ValueError(
            "This catalogue has no files table, which a remote Store needs"
        )
    from LiuXin_alpha.ingest import remote_html
    from LiuXin_alpha.storage.reconcile import store_db_sync

    declare = {
        "rclone": store_db_sync.ensure_rclone_http_readonly_store,
        "wget": remote_html.ensure_wget_html_readonly_store,
        "native": remote_html.ensure_native_html_readonly_store,
    }[mode]
    row, _ = declare(
        database, store_kind=options["store_kind"], **_remote_settings(options, rate)
    )
    return SyncedStore(str(row["store_uuid"]), row["store_name"], int(row["store_id"]))


def _remote_root(options: Mapping[str, Any]) -> str:
    """Spell the captured root as declaring its Store wrote it."""
    from LiuXin_alpha.ingest import remote_html
    from LiuXin_alpha.storage.reconcile import store_db_sync

    normalise = (
        store_db_sync if sync_mode(options) == "rclone" else remote_html
    )._normalize_remote_root
    root: str = normalise(options["store_root_uri"])
    return root


def record_files(
    database: Any,
    storage: Callable[[], Any],
    options: Mapping[str, Any],
    store: SyncedStore,
    files: tuple[FoundFile, ...],
) -> Registered:
    """Record files in the captured Store, joining any open transaction."""
    label = options["source_label"]
    if sync_mode(options) == "local":
        from LiuXin_alpha.ingest.native_disk import disk_root, record_disk_files

        manager, store_ref = storage(), UUID(store.store_uuid)
        root = disk_root(options["store_root_uri"])
        if manager.get_store_configuration(store_ref).store_root_uri not in (
            str(root),
            root.as_uri(),
        ):
            raise ValueError("Files belong to another Store")
        return record_disk_files(manager, store_ref, files, source_label=label)
    from LiuXin_alpha.storage.reconcile.file_registration import register_files

    known = database.macros.get_rows("stores", where={"store_id": store.store_id})
    if (
        len(known) != 1
        or str(known[0]["store_uuid"]) != store.store_uuid
        or known[0]["store_root_uri"] != _remote_root(options)
    ):
        raise ValueError("Files belong to another Store")
    assert store.store_id is not None
    return register_files(
        database,
        files,
        store_id=store.store_id,
        source_label=label,
        attach_store_links=options["attach_store_links"],
    )


class OpenedCatalogue:
    """Record through a library this job opened for itself."""

    def __init__(self, library: Any, options: Mapping[str, Any]):
        self._library, self._options = library, options
        self._store: SyncedStore | None = None

    def begin(self, rate: float | None) -> SyncedStore:
        self._store = declare_store(
            self._library.db, lambda: self._library.storage, self._options, rate
        )
        return self._store

    def record(self, files: tuple[FoundFile, ...]) -> Registered:
        assert self._store is not None
        return record_files(
            self._library.db,
            lambda: self._library.storage,
            self._options,
            self._store,
            files,
        )


# --- the worker ----------------------------------------------------------------------


class OwnedCatalogue:
    """Send a scan's facts to the Core which owns the catalogue."""

    def __init__(
        self,
        gateway: WorkerGateway,
        claim: WorkerClaim,
        sync_id: str,
        checkpoint: Callable[[], None],
    ):
        self._gateway, self._claim = gateway, claim
        self._sync_id, self._checkpoint = sync_id, checkpoint
        self._store: dict[str, Any] | None = None
        self._position = 0

    def _send(self, command: CoreCommand) -> dict[str, Any]:
        try:
            answer = self._gateway.deliver(command, self._checkpoint)
        except Exception:
            # Being cancelled explains a refusal better than the refusal does.
            self._checkpoint()
            raise
        if not answer.ok:
            raise CoreDispatchError(answer.error or "Worker batch failed")
        result: dict[str, Any] = answer.result
        return result

    def begin(self, rate: float | None) -> SyncedStore:
        payload = {"claim": asdict(self._claim), "crawl_rate": rate}
        self._store = self._send(
            CoreCommand(BEGIN_ROUTE, payload, command_id=uuid4().hex)
        )["store"]
        assert self._store is not None
        return SyncedStore(**self._store)

    def record(self, files: tuple[FoundFile, ...]) -> Registered:
        refused = Registered()
        waiting = []
        for found in files:
            if len(canonical(asdict(found))) > MAX_FACT_BYTES:
                refused.refuse(found, f"{found.key[:200]}: name or address is too long")
            else:
                waiting.append(found)
        while waiting:
            done = self._submit(waiting)
            if not done.failed:
                done.errors, done.failed = refused.errors, refused.failed
                return done
            # Nothing of that batch was kept. Send it again without what failed.
            refused.errors += done.errors
            refused.failed += done.failed
            waiting = [found for found in waiting if found.key not in done.failed]
        return refused

    def _submit(self, files: list[FoundFile]) -> Registered:
        assert self._store is not None
        batch = FoundFilesBatch(
            self._sync_id, self._position, self._store, [asdict(f) for f in files]
        )
        self._position += 1
        payload = {"claim": asdict(self._claim), "batch": asdict(batch)}
        answer = self._send(
            CoreCommand(RECORD_ROUTE, payload, command_id=batch.batch_id)
        )
        return Registered(**answer["registered"])


def _crawl_rate(options: Mapping[str, Any]) -> float | None:
    """Resolve the crawl rate here, where the job's captured preferences are in force."""
    rate: float | None = options["max_http_requests_per_hour"]
    mode = sync_mode(options)
    if rate is not None or mode == "local":
        return rate
    if mode == "rclone":
        from LiuXin_alpha.storage.store_backend_plugins.rclone_http_readonly import (
            get_default_rclone_http_requests_per_hour,
        )

        return get_default_rclone_http_requests_per_hour()
    from LiuXin_alpha.ingest.sources import get_default_crawler_http_requests_per_hour

    return get_default_crawler_http_requests_per_hour()


def synchronise(
    catalogue: SyncCatalogue,
    options: Mapping[str, Any],
    *,
    checkpoint: Callable[[], None],
    progress: Any = None,
) -> Any:
    """Scan the captured Store and record what it holds; return that mode's report."""
    mode = sync_mode(options)
    if mode == "local":
        return _synchronise_disk(catalogue, options, checkpoint, progress)
    rate = _crawl_rate(options)
    store = catalogue.begin(rate)
    settings = _remote_settings(options, rate)

    def make_sink(counted: Counted) -> FileSink:
        return BatchingSink(
            catalogue.record,
            counted,
            size=MAX_FILES,
            wait_s=MAX_WAIT_S,
            check=checkpoint,
        )

    if mode == "rclone":
        from LiuXin_alpha.storage.reconcile.models import (
            UnmanagedDiskRegistrationReport,
        )
        from LiuXin_alpha.storage.reconcile.store_db_sync import (
            build_rclone_http_backend,
            list_rclone_store_files,
        )

        remote = build_rclone_http_backend(store_uuid=store.store_uuid, **settings)
        return list_rclone_store_files(
            UnmanagedDiskRegistrationReport(
                store_row_id=store.store_id,
                store_root_uri=str(remote.url),
                store_name=store.store_name,
            ),
            backend=remote,
            make_sink=make_sink,
            ebook_extensions=options["ebook_extensions"],
            capture_hashes=options["capture_hashes"],
            progress_callback=progress,
        )
    from LiuXin_alpha.ingest.models import RemoteHtmlRegistrationReport
    from LiuXin_alpha.ingest.pipelines import discover_html_store_files
    from LiuXin_alpha.ingest.remote_html import (
        build_native_html_backend,
        build_wget_html_backend,
    )

    site: Any = (
        build_wget_html_backend if mode == "wget" else build_native_html_backend
    )(store_uuid=store.store_uuid, **settings)
    assert store.store_id is not None
    return discover_html_store_files(
        RemoteHtmlRegistrationReport(
            store_row_id=store.store_id,
            store_root_uri=str(site.url),
            store_name=store.store_name,
        ),
        discovery_source=site,
        mode="wget" if mode == "wget" else "native_html",
        make_sink=make_sink,
        ebook_extensions=options["ebook_extensions"],
        incremental_db_writes=bool(options["crawler_incremental_db_writes"]),
        progress_callback=progress,
    )


def _synchronise_disk(
    catalogue: SyncCatalogue,
    options: Mapping[str, Any],
    checkpoint: Callable[[], None],
    progress: Any,
) -> Any:
    import time

    from LiuXin_alpha.ingest.native_disk import (
        NativeDiskReport,
        count_into,
        disk_root,
        measure_file,
        scan_disk,
    )

    if not options["compute_hash"] or not options["attach_store_links"]:
        raise ValueError(
            "Native disk registration requires hashes and Replica locations"
        )
    started = time.monotonic()
    root = disk_root(options["store_root_uri"])
    store = catalogue.begin(None)
    report = NativeDiskReport(store.store_uuid, root.as_uri(), store.store_name)
    # No time limit: an unchanged folder then repeats its batches exactly.
    sink = BatchingSink(
        catalogue.record,
        count_into(report),
        size=MAX_FILES,
        max_bytes=MAX_HASHED_BYTES,
        check=checkpoint,
    )
    scan_disk(
        report,
        root,
        measure_file,
        accept=sink.add,
        ebook_extensions=options["ebook_extensions"],
        follow_symlinks=options["follow_symlinks"],
        checkpoint=checkpoint,
        progress_callback=progress,
    )
    sink.flush()
    report.duration_seconds = time.monotonic() - started
    return report


# --- the owner -----------------------------------------------------------------------


class _NothingToKeep(Exception):
    """Leave the owner's transaction with a batch which must not, or need not, commit."""

    def __init__(self, registered: dict[str, Any]):
        self.registered = registered


def _captured_run(runtime: Any, claim: WorkerClaim) -> tuple[Any, dict[str, Any]]:
    """Check the claim and read its job's scan, with the defaults the worker used."""
    from LiuXin_alpha.core.claimed_work import bound_options

    run, function, captured = check_run(runtime, claim, *SCANS)
    return run, dict(SCANS[function](bound_options(function, captured)))


def begin(runtime: Any, command: CoreCommand) -> dict[str, Any]:
    """Declare the claimed job's Store and make it usable before replying."""
    require_capability(runtime)
    payload = command.payload
    try:
        if set(payload) != {"claim", "crawl_rate"}:
            raise ValueError
        claim = decode_claim(payload["claim"])
        rate = payload["crawl_rate"]
        if rate is not None and (type(rate) not in (int, float) or not rate >= 0):
            raise ValueError
    except (TypeError, ValueError, KeyError) as error:
        raise CoreDispatchError("Invalid Store synchronisation request") from error
    _, options = _captured_run(runtime, claim)
    store = declare_store(runtime.database, step_storage(runtime), options, rate)
    if sync_mode(options) != "local":
        # These rows are written outside the metadata API and the storage manager.
        runtime.services.reconcile({"source": "store_sync"})
        library = getattr(runtime, "_library_services", None)
        manager = getattr(library, "storage", None)
        if manager is not None:
            manager.synchronize_configurations()
    return {"store": asdict(store)}


def _decode_batch(payload: Any) -> tuple[WorkerClaim, FoundFilesBatch]:
    if len(canonical(payload)) > MAX_BATCH_BYTES:
        raise CoreDispatchError("Worker batch exceeds payload limit")
    try:
        if set(payload) != {"claim", "batch"}:
            raise ValueError
        claim = decode_claim(payload["claim"])
        batch = FoundFilesBatch(**payload["batch"])
        if (
            not short_text(batch.sync_id)
            or type(batch.position) is not int
            or batch.position < 0
            or type(batch.files) is not list
            or not 1 <= len(batch.files) <= MAX_FILES
        ):
            raise ValueError
        SyncedStore(**batch.store)
        for fact in batch.files:
            _check_fact(FoundFile(**fact))
    except (TypeError, ValueError, KeyError) as error:
        raise CoreDispatchError("Invalid declarative worker batch") from error
    return claim, batch


def _check_fact(found: FoundFile) -> None:
    """Refuse a fact no scanner here could have produced."""
    if (
        not isinstance(found.key, str)
        or not found.key
        or "\x00" in found.key
        or not isinstance(found.source, str)
        or type(found.size) is not int
        or found.size < 0
        or type(found.modified_ms) not in (int, type(None))
        or (
            found.sha256 is not None
            and (
                not isinstance(found.sha256, str)
                or len(found.sha256) != 64
                or set(found.sha256) - set("0123456789abcdef")
            )
        )
    ):
        raise ValueError("Invalid file fact")


def _check_batch(runtime: Any, claim: WorkerClaim, batch: FoundFilesBatch) -> Any:
    run, options = _captured_run(runtime, claim)
    if batch.sync_id != sync_identity(options):
        raise CoreDispatchError("Worker batch belongs to another synchronisation")
    if sync_mode(options) == "local":
        for fact in batch.files:
            path = PurePosixPath(fact["key"])
            if path.is_absolute() or ".." in path.parts or fact["sha256"] is None:
                raise CoreDispatchError("Worker batch names a file outside its Store")
    return run, options


def sync_identity(options: Mapping[str, Any]) -> str:
    """Name one requested synchronisation, the same for each attempt at it."""
    return str(options.get("sync_id") or digest(dict(options)))


def record(runtime: Any, command: CoreCommand) -> dict[str, Any]:
    """Record one whole batch and its receipt together, or nothing.

    When some files cannot be recorded the answer names them and nothing is kept. Nor
    is anything written for files the catalogue already describes.
    """
    from LiuXin_alpha.core import command_recovery
    from LiuXin_alpha.core.workflow_context import workflow_context

    require_capability(runtime)
    claim, batch = _decode_batch(command.payload)
    if command.command_id != batch.batch_id:
        raise CoreDispatchError("Worker batch requires its stable command ID")
    run, options = _check_batch(runtime, claim, batch)
    semantic = CoreCommand(RECORD_ROUTE, asdict(batch), command_id=batch.batch_id)

    def apply(owner: Any, request: CoreCommand) -> dict[str, Any]:
        done = record_files(
            owner.database,
            step_storage(owner),
            options,
            SyncedStore(**batch.store),
            tuple(FoundFile(**fact) for fact in batch.files),
        )
        return {
            "registered": done.to_dict(),
            "persistence": "pending",
            "cache": "deferred",
            "generation": None,
        }

    def commit(api: Any) -> dict[str, Any]:
        result: dict[str, Any] = command_recovery.execute(
            runtime, semantic, apply, ("admin",)
        )
        _check_batch(runtime, claim, batch)
        # A receipt holding a failure would make every retry of this job repeat it,
        # and receipts are kept for good, so repeating an unchanged scan adds none.
        done = Registered(**result["registered"])
        if done.failed or not done.changed:
            raise _NothingToKeep(result["registered"])
        return result

    try:
        with workflow_context(run_context(runtime, claim, run), claim.library_uuid):
            receipt = runtime.services.metadata.batch(commit)
    except _NothingToKeep as outcome:
        return {
            "registered": outcome.registered,
            "persistence": "none",
            "cache": "unchanged",
            "generation": None,
        }
    return {
        **receipt.result,
        "persistence": receipt.persistence,
        "cache": receipt.cache,
        "generation": receipt.generation,
    }


def install(runtime: Any) -> None:
    """Add the owner's half; both must stay available to a job while Core drains."""
    for route, handler, summary in (
        (BEGIN_ROUTE, begin, "Declare the Store a claimed synchronisation fills."),
        (RECORD_ROUTE, record, "Record one claim-fenced batch of found files."),
    ):
        runtime._lifecycle.worker_operations.add(route)
        runtime.register_command_handler(
            route,
            handler,
            remote_capabilities=("admin",),
            recovery="desired_state",
            capability_check=capability_reason,
            summary=summary,
        )
