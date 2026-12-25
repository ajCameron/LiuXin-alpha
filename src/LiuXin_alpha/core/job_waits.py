"""Wait for managed jobs without outliving Core or holding its request capacity.

A wait only observes a job. It is therefore never a reason to keep Core open: once
shutdown starts, a queued job may not run again until the next owner opens the
catalogue, so an unlimited wait on one would otherwise never return.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from LiuXin_alpha.core.runtime import CoreRuntime

# Queries which only observe a job until it finishes or their own timeout passes.
WAIT_OPERATIONS = frozenset({"jobs.wait", "jobs.result"})
# Longest pause before an in-process wait notices that Core is closing.
WAIT_SLICE_S = 0.25
# Longest single wait served to an HTTP client. Clients repeat it as needed, so a
# client which disappears occupies its handler for no longer than this.
REMOTE_WAIT_S = 5.0
# Pause between polls which the server answered without waiting.
_POLL_PAUSE_S = 0.25


def is_wait(name: object) -> bool:
    """Classify a query name exactly as dispatch normalizes it."""
    return str(name).strip().lower() in WAIT_OPERATIONS


def wait_for_job(runtime: CoreRuntime, job_id: str, timeout: float | None) -> Any:
    """Return the job once it finishes, the timeout passes, or Core starts closing.

    The returned job may still be pending or running. The manager validates short
    and malformed timeouts itself.
    """
    manager = runtime.job_manager
    if timeout is not None and not timeout > WAIT_SLICE_S:
        return manager.wait(job_id, timeout=timeout)
    deadline = None if timeout is None else time.monotonic() + timeout
    while True:
        remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
        pause = WAIT_SLICE_S if remaining is None else min(WAIT_SLICE_S, remaining)
        job = manager.wait(job_id, timeout=pause)
        if job.done or remaining == 0 or runtime.is_shutdown:
            return job


def bounded_payload(payload: Mapping[str, Any], limit: float) -> dict[str, Any]:
    """Cap one wait request, leaving malformed timeouts for payload validation."""
    result = dict(payload)
    key = "timeout_s" if "timeout_s" in result else "timeout"
    requested = result.get(key)
    if requested is None or (type(requested) in (int, float) and requested > limit):
        result.pop("timeout", None)
        result["timeout_s"] = limit
    return result


def follow_job(
    send: Callable[[str, dict[str, Any]], Any],
    name: str,
    payload: Mapping[str, Any],
    *,
    request_timeout_s: float,
    retryable: Callable[[Exception], bool],
) -> Any:
    """Turn one logical remote wait into requests which each fit the HTTP timeout.

    ``send`` performs one query and returns its result. Capacity refusals are
    retried, because waiting changes nothing. Every other failure propagates,
    including Core closing. The answer comes from the caller's own operation, so its
    result and errors keep their usual shape.
    """
    requested = payload.get("timeout_s", payload.get("timeout"))
    if requested is not None and (
        type(requested) not in (int, float) or not requested > 0
    ):
        return send(name, dict(payload))
    deadline = None if requested is None else time.monotonic() + requested
    longest = min(REMOTE_WAIT_S, max(0.1, request_timeout_s / 2))
    final = {k: v for k, v in payload.items() if k != "timeout"} | {"timeout_s": 0}
    while True:
        remaining = None if deadline is None else max(0.0, deadline - time.monotonic())
        pause = longest if remaining is None else min(longest, remaining)
        started = time.monotonic()
        finished = False
        try:
            answer = send("jobs.wait", {**final, "timeout_s": pause})
            job = answer.get("job") if isinstance(answer, Mapping) else None
            state = str(job.get("state") if isinstance(job, Mapping) else "").lower()
            finished = state not in {"pending", "running"}
        except Exception as error:
            if not retryable(error) or remaining == 0:
                raise
        if finished or remaining == 0:
            if name.strip().lower() == "jobs.wait":
                return answer
            return send(name, final)
        if time.monotonic() - started < pause:
            time.sleep(min(_POLL_PAUSE_S, pause))
