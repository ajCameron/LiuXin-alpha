"""Bounded declarative worker submissions through the catalogue owner."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any
from uuid import UUID
from weakref import ref

from LiuXin_alpha.core.commands import CoreCommand, CoreCommandResult
from LiuXin_alpha.core.errors import CoreDispatchError

if TYPE_CHECKING:
    from LiuXin_alpha_plugins.api.jobs.contracts import JobRunContext

    from LiuXin_alpha.core.api import CoreClientAPI
    from LiuXin_alpha.jobs.models import JobRun

SUBMIT_ROUTE = "workers.batch.submit"
APPLY_ROUTE = "ingest.metadata.apply.start"
MAX_BATCH_BYTES = 256 * 1024
_BUSY = ("busy", "capacity_exhausted")
WORKFLOW = "run_ingest_metadata_apply_job"
_clients: dict[str, Any] = {}
# The Core whose own worker is running this workflow. A library UUID cannot select
# it, because a copied catalogue opened in the same process shares that UUID.
_owner: ContextVar[Any | None] = ContextVar("core_worker_owner", default=None)


def canonical(value: Any) -> bytes:
    try:
        return json.dumps(
            value, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode()
    except (TypeError, ValueError, RecursionError) as error:
        raise CoreDispatchError("Worker payload must be strict JSON") from error


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


@dataclass(frozen=True)
class WorkerClaim:
    """Identify the leased durable run on whose behalf a worker submits."""

    library_uuid: str
    ledger_uuid: str
    run_id: int
    worker_id: str
    lease_token: str

    @classmethod
    def of(cls, context: JobRunContext, library_uuid: str) -> WorkerClaim:
        """Take the claim of the run this worker is executing."""
        return cls(
            library_uuid,
            context.repository.ledger_uuid,
            context.job_run_id,
            context.worker_id,
            context.lease_token,
        )


@dataclass(frozen=True)
class MetadataBookBatch:
    """One book of an approved metadata plan, keyed so a retry is recognised."""

    application_id: str
    plan_digest: str
    position: int
    store: dict[str, Any]
    book: dict[str, Any]

    @property
    def batch_id(self) -> str:
        return "worker-batch:" + digest([self.application_id, self.position])


class _BookNotWritten(Exception):
    """Leave the owner's transaction with a failed book, and without a receipt."""

    def __init__(self, book: dict[str, Any]):
        super().__init__(book.get("reason"))
        self.book = book


class WorkerGateway:
    """Use the same Core client contract for local and HTTP clients."""

    def __init__(self, client: CoreClientAPI):
        self._client = client

    def submit(self, claim: WorkerClaim, batch: MetadataBookBatch) -> CoreCommandResult:
        payload = {"claim": asdict(claim), "batch": asdict(batch)}
        _decode(payload)
        return self.deliver(
            CoreCommand(SUBMIT_ROUTE, payload, command_id=batch.batch_id)
        )

    def deliver(
        self, command: CoreCommand, checkpoint: Callable[[], None] | None = None
    ) -> CoreCommandResult:
        """Send one submission; with a checkpoint, wait out an owner too busy to take it.

        A busy owner refuses before it starts anything, so the same command may be sent
        again. A worker which has done hours of work should not lose it to that.
        """
        while True:
            try:
                return self._client.execute_command(command)
            except Exception as error:
                if checkpoint is None or getattr(error, "code", None) not in _BUSY:
                    raise
                checkpoint()
                time.sleep(0.1)

    def core(self, refusal: str) -> Any:
        """Give the owning Core itself, which only a worker in its process may use."""
        from LiuXin_alpha.core.runtime import CoreRuntime

        runtime: Any = self._client
        # Not hasattr: a remote client answers to any name.
        if not isinstance(runtime, CoreRuntime):
            raise CoreDispatchError(refusal, code="capability_unavailable")
        return runtime

    def lend_store(
        self, claim: WorkerClaim, store_ref: UUID, functions: tuple[str, ...]
    ) -> Any:
        """Lend a claimed job a Store, so it can move file contents outside Core's lock.

        The Store is a live object, so this needs a worker inside the owner's process.
        """
        runtime = self.core("Stores can only be lent to workers in Core's own process")
        with runtime._command_lock:
            check_run(runtime, claim, *functions)
            return step_storage(runtime)().get_store(store_ref)


@contextmanager
def worker_owner(runtime: Any | None) -> Iterator[None]:
    """Bind workflows run by a Core's own worker to that Core."""
    token = _owner.set(runtime)
    try:
        yield
    finally:
        _owner.reset(token)


def find_gateway(library_uuid: str) -> WorkerGateway | None:
    """Use this worker's own Core, or a client bound in a separate worker process."""
    owner = _owner.get()
    if owner is not None:
        return WorkerGateway(owner)
    if library_uuid in _clients:
        return WorkerGateway(_clients[library_uuid])
    return None


def local_gateway(library_uuid: str) -> WorkerGateway:
    """Require a gateway to the owner of this library."""
    gateway = find_gateway(library_uuid)
    if gateway is None:
        raise CoreDispatchError("No installed worker gateway for this library")
    return gateway


def configure_worker_client(library_uuid: str, client: CoreClientAPI) -> None:
    """Bind an existing owner client in a separate worker process; never start Core."""
    _clients[library_uuid] = client


def short_text(value: Any) -> bool:
    """Recognise the bounded identities a claim or batch may carry."""
    return isinstance(value, str) and bool(value.strip()) and len(value) <= 200


def decode_claim(payload: Any) -> WorkerClaim:
    """Rebuild a claim, raising an ordinary error for anything malformed."""
    claim = WorkerClaim(**payload)
    if type(claim.run_id) is not int or claim.run_id < 1:
        raise ValueError
    if not all(
        map(
            short_text,
            (
                claim.library_uuid,
                claim.ledger_uuid,
                claim.worker_id,
                claim.lease_token,
            ),
        )
    ):
        raise ValueError
    return claim


def _decode(payload: Any) -> tuple[WorkerClaim, MetadataBookBatch]:
    if len(canonical(payload)) > MAX_BATCH_BYTES:
        raise CoreDispatchError("Worker batch exceeds payload limit")
    try:
        if set(payload) != {"claim", "batch"}:
            raise ValueError
        claim = decode_claim(payload["claim"])
        batch = MetadataBookBatch(**payload["batch"])
        if type(batch.position) is not int or batch.position < 0:
            raise ValueError
        if not all(map(short_text, (batch.application_id, batch.plan_digest))):
            raise ValueError
        if not isinstance(batch.store, dict) or not isinstance(batch.book, dict):
            raise ValueError
    except (TypeError, ValueError, KeyError) as error:
        raise CoreDispatchError("Invalid declarative worker batch") from error
    return claim, batch


def check_run(
    runtime: Any, claim: WorkerClaim, *functions: str
) -> tuple[JobRun, str, dict[str, Any]]:
    """Require a live claim on a run of one of these jobs.

    Return the run, which job it is, and its captured options.
    """
    from LiuXin_alpha.jobs.models import JobRunState, now_ep_k

    service = runtime._durable_jobs
    if (
        service is None
        or claim.library_uuid != str(runtime.database.uuid)
        or claim.ledger_uuid != service.repository.ledger_uuid
    ):
        raise CoreDispatchError("Worker claim belongs to another library or ledger")
    run = service.repository.check_claim(
        claim.run_id, worker_id=claim.worker_id, lease_token=claim.lease_token
    )
    if run.state != JobRunState.RUNNING or run.cancel_requested:
        raise CoreDispatchError("Worker claim is not running or was cancelled")
    if (
        run.timeout_s is not None
        and run.started_timestamp_ep_k is not None
        and now_ep_k() >= run.started_timestamp_ep_k + int(run.timeout_s * 1000)
    ):
        raise CoreDispatchError("Worker execution deadline exceeded")
    intent = json.loads(run.payload_json)
    if (
        run.job_kind != "core.workflow.v1"
        or intent.get("function") not in functions
        or intent.get("library_uuid") != claim.library_uuid
    ):
        raise CoreDispatchError("Worker claim is for other work")
    return run, intent["function"], intent.get("kwargs", {})


def run_context(runtime: Any, claim: WorkerClaim, run: JobRun) -> JobRunContext:
    """Rebuild the claimed run's context, so its cancellation also stops the owner."""
    from LiuXin_alpha.jobs.handler_api import JobRunContext
    from LiuXin_alpha.jobs.models import now_ep_k

    assert run.started_timestamp_ep_k is not None
    return JobRunContext(
        repository=runtime._durable_jobs.repository,
        job_definition_id=run.job_definition_id,
        job_run_id=claim.run_id,
        worker_id=claim.worker_id,
        started_timestamp_ep_k=run.started_timestamp_ep_k,
        lease_token=claim.lease_token,
        deadline_monotonic=None
        if run.timeout_s is None
        else time.monotonic()
        + run.timeout_s
        - (now_ep_k() - run.started_timestamp_ep_k) / 1000,
    )


def _check_claim(runtime: Any, claim: WorkerClaim, batch: MetadataBookBatch) -> JobRun:
    run, _, options = check_run(runtime, claim, WORKFLOW)
    if (
        options.get("application_id") != batch.application_id
        or options.get("plan_digest") != batch.plan_digest
        or batch.position >= len(options.get("book_digests", []))
        or options["book_digests"][batch.position] != digest([batch.store, batch.book])
    ):
        raise CoreDispatchError(
            "Worker batch does not match its captured reviewed plan"
        )
    return run


def _last_change(runtime: Any) -> int | None:
    """
    Read the number of the newest change to the catalogue, including this transaction's.

    Example:
        >>> _last_change(runtime)  # doctest: +SKIP
        412


    :param runtime: Runtime with the catalogue.
    :return: The number, or None if this catalogue doesn't log its changes.
    """
    from LiuXin_alpha.databases import change_log

    try:
        _, latest = runtime.database.macros.get_column_extrema(
            change_log.LOG_TABLE, change_log.CHANGE_ID
        )
    except Exception:  # Not knowing only means catching up again.
        return None
    return None if latest is None else int(latest)


def submit(runtime: Any, command: CoreCommand) -> dict[str, Any]:
    from LiuXin_alpha.core import command_recovery
    from LiuXin_alpha.core.program_services.ingest import _ingest_storage, cover_writer
    from LiuXin_alpha.core.workflow_context import workflow_context
    from LiuXin_alpha.catalog.matching.row_index import (
        catalog_repositories,
        refresh_indexes,
    )
    from LiuXin_alpha.ingest.embedded_metadata.applying import apply_plan

    require_capability(runtime)
    claim, batch = _decode(command.payload)
    if command.command_id != batch.batch_id:
        raise CoreDispatchError("Worker batch requires its stable command ID")
    run = _check_claim(runtime, claim, batch)
    semantic = CoreCommand(SUBMIT_ROUTE, asdict(batch), command_id=batch.batch_id)

    def apply(owner: Any, request: CoreCommand) -> dict[str, Any]:
        _check_claim(owner, claim, batch)
        storage = _ingest_storage(owner)
        report = apply_plan(
            {"store": batch.store, "books": [batch.book]},
            metadata=owner.services.metadata,
            catalog=owner.services.catalog,
            database=owner.database,
            storage=storage,
            covers=cover_writer(owner, storage),
        )
        _check_claim(owner, claim, batch)
        return {
            "book": report.books[0].to_dict(),
            "persistence": "pending",
            "cache": "deferred",
            "generation": None,
        }

    known_at: list[int | None] = []

    def commit(api: Any) -> dict[str, Any]:
        result = command_recovery.execute(runtime, semantic, apply, ("admin",))
        _check_claim(runtime, claim, batch)
        # A failed book wrote nothing. A receipt would only make every retry of
        # this application repeat the failure after its cause had been removed.
        if result["book"]["outcome"] == "failed":
            raise _BookNotWritten(result["book"])
        known_at.append(_last_change(runtime))
        return result

    # Inside the book's transaction the name indexes only see new rows. If anyone else has
    # written since the last book, perhaps renaming an author, catch up here, outside it.
    if (latest := _last_change(runtime)) is None or latest != runtime.names_known_at:
        refresh_indexes(catalog_repositories(runtime.services.catalog), at_most_every=0)
    runtime.names_known_at = None  # A book which is undone leaves its names in them.
    try:
        with workflow_context(
            run_context(runtime, claim, run), claim.library_uuid
        ):
            receipt = runtime.services.metadata.batch(commit)
        runtime.names_known_at = known_at[-1]
    except _BookNotWritten as failure:
        return {
            "book": failure.book,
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
    """Install before starting workers/HTTP; submit must remain admitted during drain."""
    from LiuXin_alpha.core import claimed_work, store_sync_workflow
    from LiuXin_alpha.core.metadata_apply_workflow import start

    if getattr(runtime, "_durable_jobs", None) is not None:
        runtime._durable_jobs.owner = ref(runtime)
    runtime._lifecycle.worker_operations.add(SUBMIT_ROUTE)
    runtime.register_command_handler(
        SUBMIT_ROUTE,
        submit,
        remote_capabilities=("admin",),
        recovery="desired_state",
        capability_check=capability_reason,
        summary="Apply one claim-fenced reviewed metadata book.",
    )
    runtime.register_command_handler(
        APPLY_ROUTE,
        start,
        remote_capabilities=("admin",),
        recovery="submission",
        capability_check=capability_reason,
        summary="Queue application of a reviewed metadata plan.",
    )
    store_sync_workflow.install(runtime)
    claimed_work.install(runtime)


def require_capability(runtime: Any) -> None:
    """Refuse a worker's request where this Core cannot take one."""
    unavailable = capability_reason(runtime)
    if unavailable:
        raise CoreDispatchError(unavailable, code="capability_unavailable")


def step_storage(runtime: Any) -> Callable[[], Any]:
    """Find the owner's StorageManager only when a step needs it."""
    from LiuXin_alpha.core.program_services.ingest import _ingest_storage

    return lambda: _ingest_storage(runtime)


def capability_reason(runtime: Any) -> str | None:
    if getattr(runtime, "_durable_jobs", None) is None:
        return "Requires a configured durable jobs ledger"
    if getattr(runtime.database, "uuid", None) is None:
        return "Requires a persistent library UUID"
    return None
