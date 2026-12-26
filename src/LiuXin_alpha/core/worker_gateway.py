"""Bounded declarative worker submissions through the catalogue owner."""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import asdict, dataclass
from typing import TYPE_CHECKING, Any
from weakref import ref

from LiuXin_alpha.core.commands import CoreCommand, CoreCommandResult
from LiuXin_alpha.core.errors import CoreDispatchError

if TYPE_CHECKING:
    from LiuXin_alpha.core.api import CoreClientAPI
    from LiuXin_alpha.jobs.models import JobRun

SUBMIT_ROUTE = "workers.batch.submit"
APPLY_ROUTE = "ingest.metadata.apply.start"
MAX_BATCH_BYTES = 256 * 1024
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
        return self._client.execute_command(
            CoreCommand(SUBMIT_ROUTE, payload, command_id=batch.batch_id)
        )


@contextmanager
def worker_owner(runtime: Any | None) -> Iterator[None]:
    """Bind workflows run by a Core's own worker to that Core."""
    token = _owner.set(runtime)
    try:
        yield
    finally:
        _owner.reset(token)


def local_gateway(library_uuid: str) -> WorkerGateway:
    """Use this worker's own Core, or a client bound in a separate worker process."""
    owner = _owner.get()
    if owner is not None:
        return WorkerGateway(owner)
    if library_uuid in _clients:
        return WorkerGateway(_clients[library_uuid])
    raise CoreDispatchError("No installed worker gateway for this library")


def configure_worker_client(library_uuid: str, client: CoreClientAPI) -> None:
    """Bind an existing owner client in a separate worker process; never start Core."""
    _clients[library_uuid] = client


def _decode(payload: Any) -> tuple[WorkerClaim, MetadataBookBatch]:
    if len(canonical(payload)) > MAX_BATCH_BYTES:
        raise CoreDispatchError("Worker batch exceeds payload limit")
    try:
        if set(payload) != {"claim", "batch"}:
            raise ValueError
        claim = WorkerClaim(**payload["claim"])
        batch = MetadataBookBatch(**payload["batch"])
        if type(claim.run_id) is not int or claim.run_id < 1:
            raise ValueError
        if type(batch.position) is not int or batch.position < 0:
            raise ValueError
        for value in (
            claim.library_uuid,
            claim.ledger_uuid,
            claim.worker_id,
            claim.lease_token,
            batch.application_id,
            batch.plan_digest,
        ):
            if not isinstance(value, str) or not value.strip() or len(value) > 200:
                raise ValueError
        if not isinstance(batch.store, dict) or not isinstance(batch.book, dict):
            raise ValueError
    except (TypeError, ValueError, KeyError) as error:
        raise CoreDispatchError("Invalid declarative worker batch") from error
    return claim, batch


def _check_claim(runtime: Any, claim: WorkerClaim, batch: MetadataBookBatch) -> JobRun:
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
    options = intent.get("kwargs", {})
    if (
        run.job_kind != "core.workflow.v1"
        or intent.get("function") != WORKFLOW
        or intent.get("library_uuid") != claim.library_uuid
        or options.get("application_id") != batch.application_id
        or options.get("plan_digest") != batch.plan_digest
        or batch.position >= len(options.get("book_digests", []))
        or options["book_digests"][batch.position] != digest([batch.store, batch.book])
    ):
        raise CoreDispatchError(
            "Worker batch does not match its captured reviewed plan"
        )
    return run


def submit(runtime: Any, command: CoreCommand) -> dict[str, Any]:
    from LiuXin_alpha.core import command_recovery
    from LiuXin_alpha.core.program_services.ingest import _ingest_storage
    from LiuXin_alpha.core.workflow_context import workflow_context
    from LiuXin_alpha.ingest.embedded_metadata.applying import apply_plan
    from LiuXin_alpha.jobs.handler_api import JobRunContext
    from LiuXin_alpha.jobs.models import now_ep_k

    unavailable = capability_reason(runtime)
    if unavailable:
        raise CoreDispatchError(unavailable, code="capability_unavailable")
    claim, batch = _decode(command.payload)
    if command.command_id != batch.batch_id:
        raise CoreDispatchError("Worker batch requires its stable command ID")
    run = _check_claim(runtime, claim, batch)
    deadline = None
    if run.timeout_s is not None:
        deadline = (
            time.monotonic()
            + run.timeout_s
            - (now_ep_k() - run.started_timestamp_ep_k) / 1000
        )
    context = JobRunContext(
        repository=runtime._durable_jobs.repository,
        job_definition_id=run.job_definition_id,
        job_run_id=claim.run_id,
        worker_id=claim.worker_id,
        started_timestamp_ep_k=run.started_timestamp_ep_k,
        lease_token=claim.lease_token,
        deadline_monotonic=deadline,
    )
    semantic = CoreCommand(SUBMIT_ROUTE, asdict(batch), command_id=batch.batch_id)

    def apply(owner: Any, request: CoreCommand) -> dict[str, Any]:
        _check_claim(owner, claim, batch)
        report = apply_plan(
            {"store": batch.store, "books": [batch.book]},
            metadata=owner.services.metadata,
            catalog=owner.services.catalog,
            database=owner.database,
            storage=_ingest_storage(owner),
        )
        _check_claim(owner, claim, batch)
        return {
            "book": report.books[0].to_dict(),
            "persistence": "pending",
            "cache": "deferred",
            "generation": None,
        }

    def commit(api: Any) -> dict[str, Any]:
        result = command_recovery.execute(runtime, semantic, apply, ("admin",))
        _check_claim(runtime, claim, batch)
        # A failed book wrote nothing. A receipt would only make every retry of
        # this application repeat the failure after its cause had been removed.
        if result["book"]["outcome"] == "failed":
            raise _BookNotWritten(result["book"])
        return result

    try:
        with workflow_context(context, claim.library_uuid):
            receipt = runtime.services.metadata.batch(commit)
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


def capability_reason(runtime: Any) -> str | None:
    if getattr(runtime, "_durable_jobs", None) is None:
        return "Requires a configured durable jobs ledger"
    if getattr(runtime.database, "uuid", None) is None:
        return "Requires a persistent library UUID"
    return None
