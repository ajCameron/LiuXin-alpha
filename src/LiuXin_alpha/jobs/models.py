"""
Model managed-job definitions, states, attempts and results.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise models through a consuming regression::

        python -m pytest -q tests/jobs/test_jobs_repository.py
"""

from __future__ import annotations

import dataclasses
import time
from enum import StrEnum
from typing import Any


class JobDefinitionState(StrEnum):
    """
    Operator-controlled scheduling state of a durable job definition.

    Example:
        Exercise JobDefinitionState through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    ENABLED = "enabled"
    PAUSED = "paused"
    DISABLED = "disabled"


class JobRunState(StrEnum):
    """
    Lifecycle state of one concrete job execution attempt.

    Example:
        Exercise JobRunState through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    QUEUED = "queued"
    LEASED = "leased"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"
    ABORTED = "aborted"


class JobTriggerKind(StrEnum):
    """
    Reason a job run was placed on the execution queue.

    Example:
        Exercise JobTriggerKind through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    MANUAL = "manual"
    SCHEDULED = "scheduled"
    DEPENDENCY = "dependency"
    REPAIR = "repair"


class JobConcurrencyPolicy(StrEnum):
    """
    Resolve scheduling when the same definition already has a live run.

    Example:
        Exercise JobConcurrencyPolicy through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    ALLOW_PARALLEL = "allow_parallel"
    SKIP_IF_RUNNING = "skip_if_running"
    REPLACE_RUNNING = "replace_running"
    QUEUE_ONE = "queue_one"


class JobResultPolicy(StrEnum):
    """
    Retention policy for completed job-run results.

    Example:
        Exercise JobResultPolicy through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    KEEP_ALL = "keep_all"
    KEEP_FAILURES = "keep_failures"
    KEEP_LATEST_ONLY = "keep_latest_only"


class JobEventKind(StrEnum):
    """
    Kinds of append-only operational events emitted by a job run.

    Example:
        Exercise JobEventKind through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    CREATED = "created"
    QUEUED = "queued"
    LEASED = "leased"
    STARTED = "started"
    PROGRESS = "progress"
    HEARTBEAT = "heartbeat"
    TIMED_OUT = "timed_out"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCEL_REQUESTED = "cancel_requested"
    CANCELLED = "cancelled"
    LOG = "log"
    ABORTED = "aborted"


@dataclasses.dataclass(slots=True, frozen=True)
class JobDefinition:
    """
    Durable configuration describing what, when, and how a job should run.

    Timeouts are captured per attempt and acknowledged at cooperative checkpoints;
    they cannot preempt arbitrary external calls. Retry eligibility requires a
    registered domain proof. Lease duration controls ownership independently.

    Example:
        Exercise JobDefinition through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    job_kind: str
    job_name: str
    payload_json: str
    job_definition_id: int | None = None
    state: JobDefinitionState = JobDefinitionState.ENABLED
    schedule_json: str | None = None
    priority: int = 100
    concurrency_policy: JobConcurrencyPolicy = JobConcurrencyPolicy.SKIP_IF_RUNNING
    result_policy: JobResultPolicy = JobResultPolicy.KEEP_FAILURES
    timeout_s: float | None = None
    max_retries: int = 0
    retry_backoff_s: float = 0.0
    heartbeat_timeout_s: float | None = None
    created_timestamp_ep_k: int | None = None
    modified_timestamp_ep_k: int | None = None
    last_queued_timestamp_ep_k: int | None = None
    last_started_timestamp_ep_k: int | None = None
    last_finished_timestamp_ep_k: int | None = None


@dataclasses.dataclass(slots=True, frozen=True)
class JobRun:
    """
    Durable state for one leased or completed execution attempt.

    Kind, label and payload are captured at enqueue. Explicit retries retain those
    inputs and record their immediate parent and incremented attempt number.
    A lease token belongs to one claim,
    including before execution, and is cleared at terminal completion. Reclaiming
    unstarted work creates a new token even when the worker name is unchanged.

    Example:
        Exercise JobRun through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    job_kind: str
    job_definition_id: int
    trigger_kind: JobTriggerKind = JobTriggerKind.MANUAL
    state: JobRunState = JobRunState.QUEUED
    attempt_number: int = 1
    job_run_id: int | None = None
    job_name: str | None = None
    retry_of_job_run_id: int | None = None
    timeout_s: float | None = None
    recovery_state: str | None = None
    admission_reason: str | None = None
    worker_id: str | None = None
    lease_token: str | None = None
    payload_json: str | None = None
    lease_expires_timestamp_ep_k: int | None = None
    cancel_requested: bool = False
    not_before_timestamp_ep_k: int | None = None
    progress_current: int | None = None
    progress_total: int | None = None
    progress_unit: str | None = None
    progress_message: str | None = None
    result_json: str | None = None
    error_text: str | None = None
    log_path: str | None = None
    queued_timestamp_ep_k: int | None = None
    started_timestamp_ep_k: int | None = None
    heartbeat_timestamp_ep_k: int | None = None
    finished_timestamp_ep_k: int | None = None


@dataclasses.dataclass(slots=True, frozen=True)
class JobProgressUpdate:
    """
    Partial progress observation supplied by a running job handler.

    Example:
        Exercise JobProgressUpdate through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    progress_current: int | None = None
    progress_total: int | None = None
    progress_unit: str | None = None
    progress_message: str | None = None


@dataclasses.dataclass(slots=True, frozen=True)
class JobRunEvent:
    """
    Append-only event associated with one durable job run.

    Example:
        Exercise JobRunEvent through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    job_run_id: int
    event_kind: JobEventKind
    event_message: str | None = None
    event_json: str | None = None
    event_id: int | None = None
    created_timestamp_ep_k: int | None = None


@dataclasses.dataclass(slots=True, frozen=True)
class JobResult:
    """
    Handler result payload normalized for jobs-engine persistence.

    Example:
        Exercise JobResult through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py
    """

    ok: bool
    result: dict[str, Any] | None = None
    error_text: str | None = None


def now_ep_k() -> int:
    """
    Return the current Unix timestamp in LiuXin's millisecond epoch form.

    Example:
        Exercise now ep k through a consuming regression::

            python -m pytest -q tests/jobs/test_jobs_repository.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """

    return int(time.time() * 1000)


__all__ = [
    "JobDefinition",
    "JobDefinitionState",
    "JobRun",
    "JobRunEvent",
    "JobRunState",
    "JobTriggerKind",
    "JobConcurrencyPolicy",
    "JobResultPolicy",
    "JobProgressUpdate",
    "JobEventKind",
    "JobResult",
    "now_ep_k",
]
