"""Render Core execution failures consistently without discarding diagnostics."""

from collections.abc import Mapping
from typing import Any


def job_failure(job_id: str, execution: Mapping[str, Any]) -> str:
    state = "timed out" if execution.get("timed_out") else "failed"
    if execution.get("aborted"):
        state = "aborted"
    lines = [f"Job {job_id} {state}."]
    detail = execution.get("traceback") or execution.get("error")
    lines.append(str(detail).strip() if detail else "Core returned no error details.")
    if execution.get("log_path"):
        lines.append(f"Job log (Core host): {execution['log_path']}")
    lines.append(f"Inspect: jobs show {job_id} --traceback")
    return "\n".join(lines)
