"""Let a job use the catalogue's owner without opening the catalogue itself.

A job does its slow work, such as reading files or building archives, by itself. What it
needs from the catalogue it asks for in named steps. Each kind of job declares its steps
here; no step takes SQL or names a function. The owner checks the job's claim, reads the
job's captured options, and runs the step in one transaction which it publishes before
replying. A job which has lost its claim, or been cancelled, changes nothing.

Long storage and database operations run as Core instead; see ``core/long_operations.py``.

For the contents of files a job asks for a Store by identity. The owner checks the claim
and lends it the Store, and the job reads and writes there without holding up Core.

A job run without an owning Core runs the same steps on a library opened for it.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager
from dataclasses import asdict, dataclass
from inspect import signature
from types import SimpleNamespace
from typing import Any, BinaryIO, Literal, Protocol
from uuid import UUID, uuid4

from LiuXin_alpha.core.commands import CoreCommand
from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.store_sync_workflow import (
    SCANS,
    OpenedCatalogue,
    OwnedCatalogue,
    SyncCatalogue,
    sync_identity,
)
from LiuXin_alpha.core.worker_gateway import (
    WorkerClaim,
    WorkerGateway,
    canonical,
    capability_reason,
    check_run,
    decode_claim,
    find_gateway,
    require_capability,
    run_context,
    short_text,
    step_storage,
)

STEP_ROUTE = "workers.step"
# A step may carry the whole plan of a large archive.
MAX_STEP_BYTES = 8 * 1024 * 1024
# Jobs which read or write the contents of Stores.
USES_STORES = (
    "run_ingest_disk_job",
    "run_provider_acquire_job",
    "run_squashfs_backup_job",
    "run_persisted_backup_job",
    "run_ingest_web_job",
    "run_ingest_metadata_plan_job",
)

# Jobs which run as Core.
LONG_OPERATIONS = ("run_application_operation_job",)


@dataclass(frozen=True)
class StepOwner:
    """What a step may use: the owner's catalogue, and what the job was asked to do."""

    database: Any
    storage: Callable[[], Any]
    options: Mapping[str, Any]
    resumed: bool = False
    services: Any = None  # CoreServices: the Catalog and the library's preferences.


@dataclass(frozen=True)
class Step:
    """One thing a kind of job may ask of the owner.

    ``write`` joins one transaction, committed only while the claim still holds.
    ``declare`` writes through owners of their own transactions, such as adding a Store.
    """

    run: Callable[[StepOwner, dict[str, Any]], dict[str, Any]]
    kind: Literal["read", "write", "declare"] = "read"


def _steps() -> dict[str, dict[str, Step]]:
    from LiuXin_alpha.core import (
        backup_workflow_steps,
        folder_import_steps,
        squashfs_publish_steps,
    )
    from LiuXin_alpha.ingest.embedded_metadata.plan_source import STEPS as plan_steps
    from LiuXin_alpha.ingest.web.steps import STEPS as web_steps

    return {
        "run_ingest_disk_job": folder_import_steps.STEPS,
        "run_persisted_backup_job": backup_workflow_steps.STEPS,
        "run_ingest_web_job": {
            name: Step(run, kind) for name, (run, kind) in web_steps.items()
        },
        "run_ingest_metadata_plan_job": {
            name: Step(run, kind) for name, (run, kind) in plan_steps.items()
        },
        "run_publish_open_squashfs_store_job": squashfs_publish_steps.STEPS,
        "run_publish_squashfs_files_job": squashfs_publish_steps.STEPS,
    }


def bound_options(function: str, captured: Mapping[str, Any]) -> dict[str, Any]:
    """Complete a job's captured options with the defaults it runs with."""
    from LiuXin_alpha.core import workflow_jobs

    options = signature(getattr(workflow_jobs, function)).bind(**captured)
    options.apply_defaults()
    return options.arguments


# --- the job -------------------------------------------------------------------------


class Work(Protocol):
    """A job's only way to the catalogue and its Stores."""

    def step(self, name: str, **arguments: Any) -> dict[str, Any]:
        """Run one of this job's declared steps."""

    def store(self, store_ref: UUID) -> Any:
        """Borrow a Store, for the contents of its files only."""

    def catalogue(self, scan: Mapping[str, Any]) -> SyncCatalogue:
        """Record the files a scan finds, for a job which scans."""

    def checkpoint(self) -> None:
        """Stop here if the job was cancelled or has run out of time."""

    def as_core(self) -> AbstractContextManager[Any]:
        """Run a long operation as Core does a command; see ``core/long_operations.py``."""


class ClaimedWork:
    """Ask the Core which owns the catalogue."""

    def __init__(
        self,
        gateway: WorkerGateway,
        claim: WorkerClaim,
        checkpoint: Callable[[], None],
    ):
        self._gateway, self._claim = gateway, claim
        self.checkpoint = checkpoint

    def step(self, name: str, **arguments: Any) -> dict[str, Any]:
        payload = {"claim": asdict(self._claim), "step": name, "arguments": arguments}
        command = CoreCommand(STEP_ROUTE, payload, command_id=uuid4().hex)
        try:
            answer = self._gateway.deliver(command, self.checkpoint)
        except Exception:
            # Being cancelled explains a refusal better than the refusal does.
            self.checkpoint()
            raise
        if not answer.ok:
            raise CoreDispatchError(answer.error or "Worker step failed")
        result: dict[str, Any] = answer.result["result"]
        return result

    def store(self, store_ref: UUID) -> Any:
        return self._gateway.lend_store(self._claim, store_ref, USES_STORES)

    def catalogue(self, scan: Mapping[str, Any]) -> SyncCatalogue:
        return OwnedCatalogue(
            self._gateway, self._claim, sync_identity(scan), self.checkpoint
        )

    @contextmanager
    def as_core(self) -> Iterator[Any]:
        from LiuXin_alpha.core.long_operations import Turn

        runtime = self._gateway.core("Long operations need a worker in Core's process")

        def check() -> None:
            self.checkpoint()
            check_run(runtime, self._claim, *LONG_OPERATIONS)

        with Turn(runtime, check).taken():
            yield runtime


class OpenedWork:
    """Use a library this job opened for itself."""

    def __init__(
        self,
        function: str,
        options: Mapping[str, Any],
        library: Any,
        checkpoint: Callable[[], None],
        services: Any = None,
    ):
        self._function, self._library = function, library
        self._owner = StepOwner(
            library.db, lambda: library.storage, options, services=services
        )
        self.checkpoint = checkpoint

    def step(self, name: str, **arguments: Any) -> dict[str, Any]:
        self.checkpoint()
        step = _steps()[self._function][name]
        if step.kind != "write":
            return step.run(self._owner, arguments)
        with self._library.db.macros.transaction(serialized=True):
            return step.run(self._owner, arguments)

    def store(self, store_ref: UUID) -> Any:
        return self._library.storage.get_store(store_ref)

    def catalogue(self, scan: Mapping[str, Any]) -> SyncCatalogue:
        return OpenedCatalogue(self._library, scan)

    @contextmanager
    def as_core(self) -> Iterator[Any]:
        # The operations need services, not another Core.
        yield SimpleNamespace(
            library=self._library,
            database=self._library.db,
            services=self._owner.services,
            durable_jobs=None,
        )


@contextmanager
def open_work(function: str, options: Mapping[str, Any]) -> Iterator[Work]:
    """Reach the owner of this job's catalogue, or open the library if there is none."""
    from LiuXin_alpha.core import workflow_jobs
    from LiuXin_alpha.core.workflow_context import (
        Cancellation,
        checkpoint,
        expected_library_uuid,
    )

    context, library_uuid = Cancellation().context, expected_library_uuid()
    gateway = None if library_uuid is None else find_gateway(library_uuid)
    if context is not None and library_uuid is not None and gateway is not None:
        yield ClaimedWork(
            gateway,
            WorkerClaim.of(context, library_uuid),
            context.raise_if_cancel_requested,
        )
        return
    with workflow_jobs._open_library_services(
        **{
            name: options[name]
            for name in (
                "database_path",
                "db_type",
                "database_metadata",
                "database_provider",
            )
        }
    ) as services:
        yield OpenedWork(
            function, options, services.library, checkpoint, services.core_services
        )


class LentStores:
    """Give an archive builder the few Store operations it uses, and nothing else."""

    def __init__(self, work: Work):
        self._work = work

    def get_store(self, store_ref: UUID) -> Any:
        return self._work.store(store_ref)

    def stat(self, location: Any) -> Any:
        return self.get_store(location.store_ref).stat(location)

    def get(self, location: Any) -> BinaryIO:
        reader: BinaryIO = self.get_store(location.store_ref).open_read(location)
        return reader

    def put(self, location: Any, source: BinaryIO, **options: Any) -> Any:
        return self.get_store(location.store_ref).put(location, source, **options)


# --- the owner -----------------------------------------------------------------------


def _decode(payload: Any) -> tuple[WorkerClaim, str, dict[str, Any]]:
    if len(canonical(payload)) > MAX_STEP_BYTES:
        raise CoreDispatchError("Worker step exceeds payload limit")
    try:
        if set(payload) != {"claim", "step", "arguments"}:
            raise ValueError
        if not short_text(payload["step"]) or type(payload["arguments"]) is not dict:
            raise ValueError
        return decode_claim(payload["claim"]), payload["step"], payload["arguments"]
    except (TypeError, ValueError, KeyError) as error:
        raise CoreDispatchError("Invalid worker step") from error


def handle(runtime: Any, command: CoreCommand) -> dict[str, Any]:
    """Run one declared step for the job which holds a live claim."""
    from LiuXin_alpha.core.workflow_context import workflow_context

    require_capability(runtime)
    claim, name, arguments = _decode(command.payload)
    declared = _steps()
    run, function, captured = check_run(runtime, claim, *declared)
    step = declared[function].get(name)
    if step is None:
        raise CoreDispatchError("This job has no such step")
    owner = StepOwner(
        runtime.database,
        step_storage(runtime),
        bound_options(function, captured),
        resumed=run.attempt_number > 1,
        services=runtime.services,
    )

    def commit(api: Any) -> dict[str, Any]:
        result = step.run(owner, arguments)
        check_run(runtime, claim, function)
        return {"result": result}

    with workflow_context(run_context(runtime, claim, run), claim.library_uuid):
        if step.kind == "write":
            answer: dict[str, Any] = runtime.services.metadata.batch(commit).result
            return answer
        if step.kind == "read":
            # PostgreSQL then looks once whether its tables have changed, not at each read.
            with runtime.database.driver.schema_write_scope():
                return {"result": step.run(owner, arguments)}
        result = step.run(owner, arguments)
    runtime.services.reconcile({"source": "worker_step"})
    return {"result": result}


def install(runtime: Any) -> None:
    """Add the owner's half, which must stay available to a job while Core drains."""
    runtime._lifecycle.worker_operations.add(STEP_ROUTE)
    runtime.register_command_handler(
        STEP_ROUTE,
        handle,
        remote_capabilities=("admin",),
        recovery="desired_state",
        capability_check=capability_reason,
        summary="Run one step a claimed job has declared.",
    )


__all__ = [
    "SCANS",
    "STEP_ROUTE",
    "ClaimedWork",
    "LentStores",
    "OpenedWork",
    "Step",
    "StepOwner",
    "Work",
    "bound_options",
    "install",
    "open_work",
]
