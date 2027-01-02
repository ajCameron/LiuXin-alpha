"""Adapt the durable ledger to Core's existing job views and utility execution.

Storage audits and catalogue maintenance share the ledger and handler registry.
Utility jobs retain their existing IDs and manager. All durable execution status
comes from JobRepository; this adapter owns polling, not a second run-state registry.
"""

from __future__ import annotations

import builtins
import json
import math
import threading
import time
import uuid
from collections.abc import Callable, Iterable
from contextlib import AbstractContextManager
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from LiuXin_alpha.core.storage_audit_jobs import AUDIT_JOB_KIND, StorageAuditHandler
from LiuXin_alpha.core.wire import to_wire
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.models import JobDefinition, JobResultPolicy, JobRun, JobRunState
from LiuXin_alpha.jobs.repository import JobRepository
from LiuXin_alpha.jobs.worker import JobWorker
from LiuXin_alpha.utils.errors import exception_message
from LiuXin_alpha.utils.jobs.api import JobBackend, JobExecution, JobRequest
from LiuXin_alpha.utils.jobs.manager import JobManagerAPI, JobState, ManagedJob

if TYPE_CHECKING:
    from LiuXin_alpha.core.library_services import LibraryServices


@dataclass
class DurableJobView(ManagedJob):
    """Carry ledger evidence alongside the existing managed-job wire view."""

    durable: dict[str, Any] = field(default_factory=dict)


# Only the Core which owns a catalogue accepts jobs for it, and wakes its worker for each.
# What a crash left behind is found at the start. So this is for the unforeseen.
OUTBOX_CHECK_SECONDS = 60.0
# How many accepted jobs are handed over at once.
OUTBOX_PAGE = 32


class DurableJobService:
    """Own one library's lazy ledger and worker with independently opened services.

    Construction opens no files or threads. Normal factory startup starts polling;
    explicit inspection composition can suppress it. Accepted work is delivered
    through the catalogue outbox. Proven continuations use the generic jobs owner.
    Maintenance uses bounded drains or opt-in polling. Shutdown stops
    polling without cancelling queued work or preempting an active handler.
    """

    def __init__(
        self,
        *,
        path: str | Path,
        library_uuid: str,
        open_library: Callable[[], AbstractContextManager[LibraryServices]],
        open_outbox_library: Callable[[], AbstractContextManager[LibraryServices]]
        | None = None,
        lease_for_s: float = 60.0,
    ) -> None:
        if not library_uuid or library_uuid.lower() == "none":
            raise ValueError("Durable work requires a persistent library UUID")
        self.path = Path(path)
        self.library_uuid = library_uuid
        self._handler = StorageAuditHandler(
            library_uuid=library_uuid,
            open_library=open_library,
            owner=lambda: self.owner(),
        )
        from LiuXin_alpha.core.maintenance_jobs import MaintenanceJobHandler

        self._maintenance_handler = MaintenanceJobHandler(
            library_uuid=library_uuid, open_library=open_library
        )
        self._open_library = open_library
        self._open_outbox_library = open_outbox_library or open_library
        self._workflow_polling = False
        self._maintenance_polling = False
        self._lease_for_s = lease_for_s
        self._lock = threading.RLock()
        self._repository: JobRepository | None = None
        self._worker: JobWorker | None = None
        self._thread: threading.Thread | None = None
        self._closed = False
        self._submitted = threading.Event()
        # Weak reference to the Core which owns this service, set when it installs
        # its worker gateway. The service must not keep a dropped Core alive.
        self.owner: Callable[[], object | None] = lambda: None

    @property
    def repository(self) -> JobRepository:
        """Open and bind the ledger on first use, independently of Core's database."""
        with self._lock:
            if self._repository is None:
                self._check_open()
                repository = JobRepository(self.path)
                repository.bind_owner(f"core.library:{self.library_uuid}")
                self._repository = repository
            return self._repository

    @staticmethod
    def handles(job_id: str) -> bool:
        return job_id.startswith("durable:")

    def _job_id(self, run_id: int | None) -> str:
        return f"durable:{self.repository.ledger_uuid}:{run_id}"

    def _run_id(self, job_id: str) -> int:
        try:
            prefix, ledger, run = job_id.split(":")
            run_id = int(run)
            if prefix != "durable" or run_id < 1:
                raise ValueError
        except (ValueError, TypeError) as error:
            raise KeyError(job_id) from error
        if ledger != self.repository.ledger_uuid:
            raise KeyError(job_id)
        return run_id

    def _check_open(self) -> None:
        if self._closed:
            raise RuntimeError("Durable job service is closed")

    def _start_worker(self) -> None:
        """Start one owned polling thread; failed startup leaves accepted work queued."""
        self._check_open()
        if self._thread is not None and self._thread.is_alive():
            return
        registry = JobHandlerRegistry()
        registry.register(self._handler)
        registry.register(self._maintenance_handler)
        from LiuXin_alpha.core.workflow_delivery import WorkflowHandler

        registry.register(
            WorkflowHandler(self.library_uuid, owner=lambda: self.owner())
        )
        worker = JobWorker(
            repository=self.repository, handlers=registry, lease_for_s=self._lease_for_s
        )
        thread = threading.Thread(
            target=self._poll_work,
            args=(worker,),
            name="core-durable-jobs",
            daemon=True,
        )
        thread.start()
        self._worker, self._thread = worker, thread

    def wake(self) -> None:
        """Have the worker look for new work now, instead of at its next regular check."""
        self._submitted.set()

    def _poll_work(self, worker: JobWorker) -> None:
        """Use the same worker registry for audits and maintenance outbox deliveries."""
        next_publication = 0.0
        next_submission = 0.0
        next_recovery = 0.0
        recovery_cursor = 0
        while not worker._stop.is_set():
            submitted = self._submitted.is_set()
            self._submitted.clear()
            if self._workflow_polling and (
                submitted or time.monotonic() >= next_recovery
            ):
                try:
                    # This opens the catalogue and holds up everybody else meanwhile. So
                    # it isn't done every time: see OUTBOX_CHECK_SECONDS.
                    if submitted or time.monotonic() >= next_submission:
                        next_submission = 0.0  # Try again soon if this fails.
                        from LiuXin_alpha.core.workflow_delivery import publish

                        if len(publish(self, limit=OUTBOX_PAGE)) < OUTBOX_PAGE:
                            next_submission = time.monotonic() + OUTBOX_CHECK_SECONDS
                    from LiuXin_alpha.jobs.recovery import resume_interrupted

                    _, recovery_cursor = resume_interrupted(
                        self.repository, worker.handlers, after_run_id=recovery_cursor
                    )
                except Exception as error:
                    from LiuXin_alpha.utils.logging import default_log

                    default_log.error(
                        "Workflow outbox delivery failed (%s)", type(error).__name__
                    )
                next_recovery = time.monotonic() + 2.0
            if self._maintenance_polling and time.monotonic() >= next_publication:
                next_publication = time.monotonic() + 2.0
                try:
                    self.publish_maintenance(limit=128)
                except Exception as error:
                    # Source obligations remain durable. The explicit command exposes errors.
                    from LiuXin_alpha.utils.logging import default_log

                    default_log.error(
                        "Maintenance outbox publication failed: %s",
                        exception_message(error),
                    )
            if worker._stop.is_set():
                break
            try:
                if not worker.run_once():
                    self._submitted.wait(0.25)
            except Exception as error:
                from LiuXin_alpha.utils.logging import default_log

                default_log.error(
                    "Durable worker poll failed (%s)", type(error).__name__
                )
                worker._stop.wait(1.0)

    def start(self) -> None:
        """Resume accepted queued work through the existing generic worker."""
        with self._lock:
            self._check_open()
            self.repository.recover_expired_runs()
            self._workflow_polling = True
            self._start_worker()

    def publish_maintenance(self, *, limit: int = 128) -> dict[str, Any]:
        """Reopen the catalogue and hand committed obligations to this library ledger."""
        from LiuXin_alpha.catalog.maintenance import catalog_maintenance
        from LiuXin_alpha.core.maintenance_jobs import publish_obligations

        with self._open_library() as services:
            return publish_obligations(
                catalog_maintenance(services.library.db),
                self.repository,
                library_uuid=self.library_uuid,
                limit=limit,
            )

    def prune_maintenance_history(
        self,
        *,
        older_than_days: int = 7,
        limit: int = 128,
        before_run_id: int | None = None,
    ) -> dict[str, Any]:
        """Retire bounded, completed maintenance history without starting a worker."""
        from LiuXin_alpha.catalog.maintenance import catalog_maintenance
        from LiuXin_alpha.core.maintenance_history import prune_maintenance_history

        with self._open_library() as services:
            return prune_maintenance_history(
                catalog_maintenance(services.library.db),
                self.repository,
                library_uuid=self.library_uuid,
                older_than_days=older_than_days,
                limit=limit,
                before_run_id=before_run_id,
            )

    def start_maintenance(self, *, limit: int = 128) -> dict[str, Any]:
        """Publish a bounded page and opt this service into continued outbox polling."""
        result = self.publish_maintenance(limit=limit)
        with self._lock:
            self._maintenance_polling = True
            self._start_worker()
        return result

    def drain_maintenance(
        self, *, max_batches: int = 1, limit: int = 128
    ) -> dict[str, Any]:
        """Drain published pages without reopening/reconciling them before every job.

        Refill after the publication budget is consumed or the worker becomes
        idle, so dependency successors and newly committed work still progress.
        max_batches remains a job-pass bound, not a publication-page count.
        Queued storage audits are left for their normal worker.
        """
        from LiuXin_alpha.core.maintenance_jobs import MAINTENANCE_JOB_KIND

        if type(max_batches) is not int or not 1 <= max_batches <= 1000:
            raise ValueError("max_batches must be between 1 and 1000")
        if type(limit) is not int or not 1 <= limit <= 500:
            raise ValueError("Maintenance publication limit must be between 1 and 500")
        registry = JobHandlerRegistry()
        registry.register(self._maintenance_handler)
        from LiuXin_alpha.core.workflow_delivery import WorkflowHandler

        registry.register(WorkflowHandler(self.library_uuid))
        worker = JobWorker(
            repository=self.repository,
            handlers=registry,
            lease_for_s=self._lease_for_s,
            job_kinds=(MAINTENANCE_JOB_KIND,),
        )
        completed = 0
        published_after = None
        for _ in range(max_batches):
            if published_after is None or completed - published_after >= limit:
                self.publish_maintenance(limit=limit)
                published_after = completed
            if not worker.run_once():
                if published_after == completed:
                    break
                # A small dependency layer may finish before its page budget.
                # Reconcile once after that progress; avoid spinning when there
                # is no runnable work or retries are waiting for their backoff.
                self.publish_maintenance(limit=limit)
                published_after = completed
                if not worker.run_once():
                    break
            completed += 1
        return {"job_passes": completed}

    def submit_audit(
        self,
        *,
        limit: int,
        offset: int,
        calculate_digests: bool,
        request_key: str,
        label: str = "Storage audit",
    ) -> str:
        """Persist normalized selection intent; the worker selects its page at execution."""
        payload = json.dumps(
            {
                "library_uuid": self.library_uuid,
                "limit": limit,
                "offset": offset,
                "calculate_digests": calculate_digests,
            },
            sort_keys=True,
            allow_nan=False,
        )
        self._handler.validate_payload(payload)
        with self._lock:
            self._check_open()
            run = self.repository.submit_job(
                JobDefinition(
                    job_kind=AUDIT_JOB_KIND,
                    job_name=label,
                    payload_json=payload,
                    result_policy=JobResultPolicy.KEEP_ALL,
                ),
                request_key=request_key,
            )
            self._start_worker()
            self.wake()
            return self._job_id(run.job_run_id)

    def _view(self, run: JobRun) -> DurableJobView:
        state = (
            "pending"
            if run.state in (JobRunState.QUEUED, JobRunState.LEASED)
            else run.state.value
        )
        terminal = state not in ("pending", "running")
        if (
            run.state is JobRunState.ABORTED
            and self._workflow_polling
            and run.recovery_state in (None, "waiting_executor")
            and not run.cancel_requested
        ):
            state, terminal = "pending", False
        execution = None
        if terminal:
            execution = JobExecution(
                ok=run.state is JobRunState.SUCCEEDED,
                result=None if run.result_json is None else json.loads(run.result_json),
                traceback=run.error_text,
                timed_out=run.state is JobRunState.TIMED_OUT,
                aborted=run.state in (JobRunState.ABORTED, JobRunState.CANCELLED),
            )
        function = "run_storage_audit"
        module = "LiuXin_alpha.core.storage_audit_jobs"
        if run.job_kind == "core.workflow.v1":
            function = json.loads(run.payload_json or "{}").get("function", "unknown")
            module = "LiuXin_alpha.core.workflow_jobs"
        elif run.job_kind != "core.storage.audit.v1":
            function = run.job_kind
            module = "LiuXin_alpha.core.maintenance_jobs"
        return DurableJobView(
            job_id=self._job_id(run.job_run_id),
            request=JobRequest(
                module_name=module,
                function_name=function,
            ),
            state=cast(JobState, state),
            label=run.job_name,
            submitted_at=(run.queued_timestamp_ep_k or 0) / 1000,
            started_at=None
            if run.started_timestamp_ep_k is None
            else run.started_timestamp_ep_k / 1000,
            finished_at=None
            if run.finished_timestamp_ep_k is None
            else run.finished_timestamp_ep_k / 1000,
            timeout_s=-1 if run.timeout_s is None else run.timeout_s,
            backend_name="durable",
            execution=execution,
            retry_of_job_id=None
            if run.retry_of_job_run_id is None
            else self._job_id(run.retry_of_job_run_id),
            durable={
                "version": 1,
                "ledger_uuid": self.repository.ledger_uuid,
                "run_id": run.job_run_id,
                "state": run.state.value,
                "attempt_number": run.attempt_number,
                "cancel_requested": run.cancel_requested,
                "recovery_state": run.recovery_state,
                "admission_reason": run.admission_reason,
                "progress": {
                    "current": run.progress_current,
                    "total": run.progress_total,
                    "unit": run.progress_unit,
                    "message": run.progress_message,
                },
            },
        )

    def get(self, job_id: str) -> DurableJobView:
        run_id = self._run_id(job_id)
        self.repository.recover_expired_runs()
        result = self._view(self.repository.get_run(run_id))
        latest = self.repository.latest_attempt(run_id)
        result.durable["current_job_id"] = self._job_id(latest.job_run_id)
        return result

    def list(self, *, states: Iterable[JobState] | None = None) -> list[ManagedJob]:
        self.repository.recover_expired_runs()
        selected = None if states is None else set(states)
        jobs = [self._view(run) for run in self.repository.list_runs()]
        return [job for job in jobs if not selected or job.state in selected]

    def list_page(
        self,
        *,
        states: Iterable[JobState] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[builtins.list[ManagedJob], int]:
        """Hydrate only the requested ledger page, retaining an SQL count."""
        selected: builtins.list[JobRunState] | None = None
        if states is not None:
            selected = []
            for state in states:
                selected.extend(
                    (JobRunState.QUEUED, JobRunState.LEASED)
                    if state == "pending"
                    else (JobRunState(state),)
                )
        rows, total = self.repository.list_runs_page(
            limit=limit,
            offset=offset,
            states=selected,
            awaiting_recovery_as_queued=self._workflow_polling,
        )
        return [self._view(run) for run in rows], total

    def wait(self, job_id: str, *, timeout: float | None = None) -> ManagedJob:
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("Wait timeout must be finite and nonnegative")
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            self.repository.recover_expired_runs()
            job = self._view(self.repository.latest_attempt(self._run_id(job_id)))
            if job.done or (deadline is not None and time.monotonic() >= deadline):
                return job
            time.sleep(
                0.05
                if deadline is None
                else min(0.05, max(0, deadline - time.monotonic()))
            )

    def result(
        self,
        job_id: str,
        *,
        timeout: float | None = None,
        raise_on_failure: bool = False,
    ) -> JobExecution:
        job = self.wait(job_id, timeout=timeout)
        if not job.done or job.execution is None:
            raise TimeoutError(f"Job {job_id} has not completed")
        if raise_on_failure and not job.execution.ok:
            raise RuntimeError(job.execution.traceback or f"Job ended as {job.state}")
        return job.execution

    def cancel(self, job_id: str) -> bool:
        return self.repository.cancel_action(self._run_id(job_id))

    def retry(
        self,
        job_id: str,
        *,
        request_key: str,
        acknowledge_possible_effects: bool = False,
    ) -> str:
        from LiuXin_alpha.core.maintenance_jobs import MAINTENANCE_JOB_KIND

        with self._lock:
            self._check_open()
            if (
                self.repository.get_run(self._run_id(job_id)).job_kind
                == MAINTENANCE_JOB_KIND
            ):
                raise ValueError(
                    "Use maintenance retry for maintenance jobs so catalogue delivery state is reset together"
                )
            run = self.repository.retry_run(
                self._run_id(job_id),
                request_key=request_key,
                acknowledge_possible_effects=acknowledge_possible_effects,
            )
            self._start_worker()
            return self._job_id(run.job_run_id)

    def events(
        self, job_id: str, *, after_event_id: int = 0, limit: int = 100
    ) -> dict[str, Any]:
        """Return a bounded stable cursor including progress and per-replica receipts."""
        if type(limit) is not int or not 1 <= limit <= 1000:
            raise ValueError("Event limit must be an integer between 1 and 1000")
        if type(after_event_id) is not int or after_event_id < 0:
            raise ValueError("Event cursor must be a nonnegative integer")
        run_id = self._run_id(job_id)
        self.get(job_id)
        page = self.repository.list_events(
            run_id, after_event_id=after_event_id, limit=limit + 1
        )
        selected = page[:limit]
        return {
            "job_id": job_id,
            "events": to_wire(selected),
            "next_cursor": selected[-1].event_id if selected else after_event_id,
            "has_more": len(page) > limit,
        }

    def stop(self, *, wait: bool = False) -> None:
        """Leave queued work durable; active work owns its independent library graph."""
        with self._lock:
            self._closed = True
            if self._worker is not None:
                self._worker.stop()
                self.wake()
            thread = self._thread
        if thread is not None and thread is not threading.current_thread():
            thread.join(timeout=None if wait else 0.25)


class RoutedJobManager(JobManagerAPI):
    """Route namespaced durable IDs while preserving borrowed utility jobs."""

    def __init__(self, utility: JobManagerAPI, durable: DurableJobService) -> None:
        self.utility = utility
        self.durable = durable

    def _owner(self, job_id: str) -> JobManagerAPI | DurableJobService:
        return self.durable if self.durable.handles(job_id) else self.utility

    def submit(
        self,
        request: JobRequest,
        *,
        timeout: float = 300,
        no_output: bool = False,
        heartbeat: Callable[[], bool] | None = None,
        backend: str | JobBackend | None = None,
        label: str | None = None,
    ) -> str:
        return self.utility.submit(
            request,
            timeout=timeout,
            no_output=no_output,
            heartbeat=heartbeat,
            backend=backend,
            label=label,
        )

    def get(self, job_id: str) -> ManagedJob:
        return self._owner(job_id).get(job_id)

    def list(self, *, states: Iterable[JobState] | None = None) -> list[ManagedJob]:
        selected = None if states is None else tuple(states)
        return self.utility.list(states=selected) + self.durable.list(states=selected)

    def list_page(
        self,
        *,
        states: Iterable[JobState] | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[builtins.list[ManagedJob], int]:
        """Preserve utility-then-ledger order without loading durable history."""
        selected = None if states is None else tuple(states)
        utility, utility_total = self.utility.list_page(
            states=selected, limit=limit, offset=offset
        )
        # The ledger count is needed even when the utility page fills the window.
        durable, durable_total = self.durable.list_page(
            states=selected,
            limit=max(1, limit - len(utility)),
            offset=max(0, offset - utility_total),
        )
        return (
            utility + durable[: limit - len(utility)],
            utility_total + durable_total,
        )

    def wait(self, job_id: str, *, timeout: float | None = None) -> ManagedJob:
        return self._owner(job_id).wait(job_id, timeout=timeout)

    def result(
        self,
        job_id: str,
        *,
        timeout: float | None = None,
        raise_on_failure: bool = False,
    ) -> JobExecution:
        return self._owner(job_id).result(
            job_id, timeout=timeout, raise_on_failure=raise_on_failure
        )

    def cancel(self, job_id: str) -> bool:
        return self._owner(job_id).cancel(job_id)

    def retry(
        self, job_id: str, *, label: str | None = None, allow_succeeded: bool = False
    ) -> str:
        if self.durable.handles(job_id):
            if label is not None or allow_succeeded:
                raise ValueError(
                    "Durable retries preserve their label and refuse successful runs"
                )
            return self.durable.retry(job_id, request_key=uuid.uuid4().hex)
        return self.utility.retry(job_id, label=label, allow_succeeded=allow_succeeded)

    def shutdown(self, *, wait: bool = True, cancel_pending: bool = False) -> None:
        try:
            self.durable.stop(wait=wait)
        finally:
            self.utility.shutdown(wait=wait, cancel_pending=cancel_pending)
