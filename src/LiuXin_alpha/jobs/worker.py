"""Execute durable claims with renewal, fenced reporting and explicit interruption.

A lease protects ledger transitions, not arbitrary external side effects. Handlers
must cooperate at domain checkpoints; a lost process is never replayed implicitly.
"""

from __future__ import annotations

import json
import socket
import threading
import time
import uuid
from contextlib import nullcontext

from LiuXin_alpha_plugins.api.jobs.contracts import (
    JobCancelled,
    JobDeadlineExceeded,
    JobOutcomeFailure,
    JobRunContext,
)
from LiuXin_alpha_plugins.api.jobs.errors import JobLeaseLost
from LiuXin_alpha_plugins.api.jobs.models import JobProgressUpdate

from LiuXin_alpha.jobs.execution_guard import execution_guard, resource_guard
from LiuXin_alpha.jobs.handler_api import JobHandlerRegistry
from LiuXin_alpha.jobs.models import JobRun, now_ep_k
from LiuXin_alpha.jobs.repository import JobRepository
from LiuXin_alpha.utils.errors import exception_message


class JobWorker:
    """Lease one run at a time and persist only results owned by that exact claim.

    job_kinds optionally limits claims for a scoped drain. None permits every
    kind; the handler registry still determines how a claimed run is executed.
    """

    def __init__(
        self,
        *,
        repository: JobRepository,
        handlers: JobHandlerRegistry,
        worker_id: str | None = None,
        lease_for_s: float = 60.0,
        job_kinds: tuple[str, ...] | None = None,
    ) -> None:
        self.repository = repository
        self.handlers = handlers
        self.worker_id = worker_id or f"{socket.gethostname()}:{uuid.uuid4().hex}"
        self.lease_for_s = repository._lease_milliseconds(lease_for_s) / 1000
        self.job_kinds = job_kinds
        self._stop = threading.Event()
        self._admission_cursor = 0

    def _admission_reason(self, run: JobRun) -> str | None:
        """Fail closed without publishing payloads or exception text to the ledger."""
        try:
            handler = self.handlers.get(run.job_kind)
        except KeyError:
            return None  # Preserve failure for an unregistered handler.
        try:
            reason = handler.admission_reason(run.payload_json or "")
            if reason is not None and (
                not isinstance(reason, str) or not reason or len(reason) > 1000
            ):
                return "Handler returned an invalid admission decision"
            return reason
        except Exception:
            return "Handler admission could not be established"

    def _refresh_admission_holds(self) -> None:
        page = self.repository.admission_holds_page(self._admission_cursor)
        for run in page:
            assert run.job_run_id is not None
            if self.job_kinds is None or run.job_kind in self.job_kinds:
                self.repository.set_admission_hold(
                    run.job_run_id, self._admission_reason(run)
                )
        self._admission_cursor = (page[-1].job_run_id or 0) if page else 0

    def stop(self) -> None:
        """Stop polling after current work; this does not cancel an active handler."""
        self._stop.set()

    def run_once(self) -> bool:
        """Run at most one claim, including durable setup/serialization failures.

        A renewal thread keeps a long handler's claim alive independently of
        progress callbacks. Loss of that claim forbids all subsequent reporting;
        recovery records uncertain effects rather than replaying the handler.
        Cancellation is checked before execution and when accepting the receipt.
        """
        self._refresh_admission_holds()
        leased = self.repository.lease_next_run(
            worker_id=self.worker_id,
            lease_for_s=self.lease_for_s,
            job_kinds=self.job_kinds,
        )
        if leased is None:
            return False
        assert leased.job_run_id is not None
        run_id = leased.job_run_id
        claim = {"worker_id": self.worker_id, "lease_token": str(leased.lease_token)}
        try:
            reason = self._admission_reason(leased)
            if reason is not None:
                self.repository.set_admission_hold(run_id, reason, **claim)
                return True
            run = self.repository.mark_running(run_id, **claim)
        except JobLeaseLost:
            # Cancellation or recovery may win between leasing and starting.
            return True
        context = JobRunContext(
            repository=self.repository,
            job_definition_id=run.job_definition_id,
            job_run_id=run_id,
            started_timestamp_ep_k=now_ep_k(),
            lease_for_s=self.lease_for_s,
            deadline_monotonic=None
            if run.timeout_s is None
            else time.monotonic() + run.timeout_s,
            **claim,
        )
        renewal_stop = threading.Event()
        lease_lost = threading.Event()

        def renew() -> None:
            while not renewal_stop.wait(self.lease_for_s / 3):
                try:
                    self.repository.heartbeat(
                        run_id,
                        **claim,
                        lease_for_s=self.lease_for_s,
                        message="Worker lease renewal",
                    )
                except Exception:
                    # Fail closed if ownership cannot be established. Recovery
                    # will expose the expired run, even when this process survives.
                    lease_lost.set()
                    return

        renewal = threading.Thread(
            target=renew, name=f"job-lease-{run_id}", daemon=True
        )
        try:
            renewal.start()
            context.raise_if_cancel_requested()
            handler = self.handlers.get(run.job_kind)
            payload = run.payload_json
            if payload is None:
                raise ValueError("Run has no captured payload")
            handler.validate_payload(payload)
            context.raise_if_cancel_requested()
            context.update_progress(
                JobProgressUpdate(
                    progress_current=0,
                    progress_unit="steps",
                    progress_message="Starting",
                )
            )
            with (
                execution_guard(self.repository, run_id)
                if handler.guarded_execution
                else nullcontext(),
                resource_guard(self.repository, handler.execution_key(payload)),
            ):
                # Recheck after acquiring exclusion: an expired predecessor may
                # have paused before reaching this region and later survived.
                context.raise_if_cancel_requested()
                reason = self._admission_reason(run)
                if reason is not None:
                    self.repository.set_admission_hold(run_id, reason, **claim)
                    return True
                result = handler.run(payload_json=payload, run_context=context)
            if lease_lost.is_set():
                raise JobLeaseLost(f"Lease renewal failed for run {run_id}")
            result_json = json.dumps(result, sort_keys=True, allow_nan=False)
            # Returning from blocking work is a checkpoint even if the handler
            # has no explicit final check. Preserve its completed-effect receipt.
            if context.deadline_exceeded():
                self.repository.mark_timed_out(
                    run_id,
                    **claim,
                    error_text="Execution deadline reached after handler returned; inspect retained effects",
                    result_json=result_json,
                )
            else:
                self.repository.mark_succeeded(run_id, **claim, result_json=result_json)
        except JobOutcomeFailure as exc:
            try:
                finish = (
                    self.repository.mark_cancelled
                    if exc.cancelled
                    else self.repository.mark_failed
                )
                finish(
                    run_id,
                    **claim,
                    error_text=exception_message(exc),
                    result_json=json.dumps(exc.result, sort_keys=True, allow_nan=False),
                )
            except JobLeaseLost:
                pass
        except JobLeaseLost:
            pass  # The old owner cannot overwrite the current run or its events.
        except JobDeadlineExceeded as exc:
            try:
                self.repository.mark_timed_out(
                    run_id,
                    **claim,
                    error_text=exception_message(exc),
                    result_json=None
                    if exc.result is None
                    else json.dumps(exc.result, allow_nan=False),
                )
            except JobLeaseLost:
                pass
        except JobCancelled as exc:
            self._finish_if_owned(run_id, claim, exception_message(exc), cancelled=True)
        except Exception as exc:
            self._finish_if_owned(run_id, claim, exception_message(exc))
        finally:
            renewal_stop.set()
            if renewal.ident is not None:
                renewal.join()
        return True

    def _finish_if_owned(
        self, run_id: int, claim: dict[str, str], error: str, *, cancelled: bool = False
    ) -> None:
        """Persist handler failure only if this worker still owns the live claim."""
        try:
            finish = (
                self.repository.mark_cancelled
                if cancelled
                else self.repository.mark_failed
            )
            finish(run_id, **claim, error_text=error)
        except JobLeaseLost:
            pass

    def run_forever(self, *, poll_interval_s: float = 5.0) -> None:
        """Poll responsively until stopped; explicit stop does not interrupt work."""
        while not self._stop.is_set():
            if not self.run_once():
                self._stop.wait(max(0.0, float(poll_interval_s)))


__all__ = ["JobWorker"]
