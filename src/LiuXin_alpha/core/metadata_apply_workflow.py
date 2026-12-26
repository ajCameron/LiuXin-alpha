"""Read reviewed plans in durable workers; submit each book to the owner."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from LiuXin_alpha.core.errors import CoreDispatchError
from LiuXin_alpha.core.worker_gateway import (
    MAX_BATCH_BYTES,
    WORKFLOW,
    MetadataBookBatch,
    WorkerClaim,
    canonical,
    capability_reason,
    digest,
    local_gateway,
)

MAX_PLAN_BYTES = 16 * 1024 * 1024
MAX_BOOKS = 4096


def reviewed_plan(path: str) -> dict[str, Any]:
    from LiuXin_alpha.ingest.embedded_metadata.applying import load_plan

    plan = load_plan(path, max_bytes=MAX_PLAN_BYTES)
    if len(plan["books"]) > MAX_BOOKS or len(canonical(plan)) > MAX_PLAN_BYTES:
        raise CoreDispatchError("Reviewed plan exceeds size limit")
    for book in plan["books"]:
        if len(canonical([plan["store"], book])) > MAX_BATCH_BYTES - 4096:
            raise CoreDispatchError("Reviewed book exceeds worker batch limit")
    return plan


def start(runtime: Any, command: Any) -> dict[str, Any]:
    from LiuXin_alpha.core.program_services.payloads import (
        _job_submit,
        _optional_int,
        _required_text,
    )

    unavailable = capability_reason(runtime)
    if unavailable:
        raise CoreDispatchError(unavailable, code="capability_unavailable")
    payload = command.payload
    allowed = {
        "plan_path",
        "store_id",
        "limit",
        "report_path",
        "books_in_result",
        "label",
        "job_timeout_s",
        "job_backend",
        "job_no_output",
    }
    if set(payload) - allowed:
        raise CoreDispatchError("Unknown metadata application option")
    path = str(Path(_required_text(payload, "plan_path")).expanduser().resolve())
    plan = reviewed_plan(path)
    store_id = _optional_int(payload, "store_id", minimum=1)
    if store_id is not None and plan["store"]["store_id"] != store_id:
        raise CoreDispatchError("Reviewed plan belongs to another Store")
    limit = _optional_int(payload, "limit", minimum=1)
    report_path = payload.get("report_path")
    if report_path is not None and (
        not isinstance(report_path, str) or not report_path.strip()
    ):
        raise CoreDispatchError("report_path must be nonblank text")
    include_books = payload.get("books_in_result", False)
    if type(include_books) is not bool:
        raise CoreDispatchError("books_in_result must be boolean")
    target = (
        str(Path(report_path).expanduser().resolve())
        if report_path
        else str(
            Path(path).with_name(
                Path(path).stem + "-apply-" + digest(command.command_id)[:16] + ".json"
            )
        )
    )
    if target == path:
        raise CoreDispatchError("Report must not overwrite the reviewed plan")
    return _job_submit(
        runtime,
        payload,
        function_name=WORKFLOW,
        kwargs={
            "library_uuid": str(runtime.database.uuid),
            "application_id": command.command_id,
            "plan_path": path,
            "plan_digest": digest(plan),
            "book_digests": [digest([plan["store"], book]) for book in plan["books"]],
            "report_path": target,
            "limit": limit,
            "books_in_result": include_books,
        },
        default_label="Apply reviewed metadata plan",
    )


def run(
    *,
    library_uuid: str,
    application_id: str,
    plan_path: str,
    plan_digest: str,
    book_digests: list[str],
    report_path: str,
    limit: int | None = None,
    books_in_result: bool = False,
) -> dict[str, Any]:
    from LiuXin_alpha.core.workflow_context import Cancellation
    from LiuXin_alpha.ingest.embedded_metadata.applying import (
        OUTCOME_FAILED,
        AppliedBook,
        ApplyReport,
        _not_attempted,
        apply_result,
        write_report,
    )
    from LiuXin_alpha.ingest.embedded_metadata.run_log import RunLog, log_path_for
    from LiuXin_alpha.jobs.handler_api import JobOutcomeFailure, JobProgressUpdate

    context = Cancellation().context
    if context is None:
        raise CoreDispatchError("Metadata application requires a durable claim")
    context.raise_if_cancel_requested()
    plan = reviewed_plan(plan_path)
    if digest(plan) != plan_digest:
        raise CoreDispatchError("Reviewed plan changed after submission")
    gateway = local_gateway(library_uuid)
    claim = WorkerClaim(
        library_uuid,
        context.repository.ledger_uuid,
        context.job_run_id,
        context.worker_id,
        context.lease_token,
    )
    report = ApplyReport(store=plan["store"], plan_path=plan_path)
    created = 0
    with RunLog(log_path_for(Path(report_path))) as log:
        log.write(
            "apply_started", plan_path=plan_path, books=len(plan["books"]), limit=limit
        )
        try:
            for position, book in enumerate(plan["books"]):
                context.raise_if_cancel_requested()
                if limit is not None and created >= limit:
                    result = _not_attempted(book)
                else:
                    try:
                        response = gateway.submit(
                            claim,
                            MetadataBookBatch(
                                application_id,
                                plan_digest,
                                position,
                                plan["store"],
                                book,
                            ),
                        )
                    except Exception:
                        context.raise_if_cancel_requested()
                        raise
                    if not response.ok:
                        raise CoreDispatchError(response.error or "Worker batch failed")
                    result = AppliedBook(**response.result["book"])
                report.books.append(result)
                created += result.outcome == "created"
                log.write("book", **result.to_dict())
                context.update_progress(
                    JobProgressUpdate(
                        progress_current=position + 1,
                        progress_total=len(plan["books"]),
                        progress_unit="books",
                        progress_message=result.title,
                    )
                )
        finally:
            write_report(report, Path(report_path))
        log.write("apply_finished", summary=report.summary())
    result = apply_result(
        report, Path(report_path), include_books=books_in_result, run_log_path=log.path
    )
    failed = [book for book in report.books if book.outcome == OUTCOME_FAILED]
    if failed and not created:
        context.raise_if_cancel_requested()
        raise JobOutcomeFailure(
            f"No books were added; {len(failed)} of {len(report.books)} failed. "
            f"First: {failed[0].title}: {failed[0].reason}. Retrying tries them again.",
            result,
        )
    return result
