"""UI-thread coordinator for durable folder and metadata application workers."""

from __future__ import annotations

from collections import deque
from uuid import uuid4

from .commands.ingest_metadata_stream import book_line
from .job_failure import job_failure


class FolderActivity:
    """Advance only from the workspace event loop; never share UI handles with workers."""

    def __init__(self, browser, source, options, metadata):
        self.browser = browser
        self.source = str(source)
        self.metadata = metadata
        self.stage = "Registering / copying"
        self.active = True
        self.cancel_requested = False
        self.cancel_sent = False
        self.receipt = {}
        self.job_id = None
        self.phase = "scan"
        self.error = ""
        self.messages = deque(maxlen=100)
        self.scan = {}
        self.planned = {}
        self.store_id = None
        self.batch = 0
        self.books_planned = 0
        self.books_created = 0
        self.offset = 0
        self.digest = None
        self.after_folder = None
        self.name = f"folder-{uuid4().hex}"
        self.changed = False
        self._submit(
            "ingest.disk.start",
            {
                "disk_path": self.source,
                "folder_options": options,
                "label": "background folder import",
            },
        )

    def _command(self, name, payload):
        return self.browser.execute_core_command(name, payload=payload)

    def _query(self, name, payload):
        return self.browser.execute_core_query(name, payload=payload)

    def _submit(self, name, payload):
        # A failed response may hide an accepted command: never automatically resubmit.
        self.receipt = self._command(name, payload) or {}
        if not (self.receipt.get("job_id") or self.receipt.get("command_id")):
            raise RuntimeError(
                "Submission returned no receipt; inspect Jobs before retrying"
            )
        self.job_id = None
        self.cancel_sent = False

    def lines(self):
        lines = [
            f"Folder import: {self.stage}",
            f"  {self.source}",
            f"  Books added: {self.books_created}; planned: {self.books_planned}",
        ]
        if self.scan:
            lines.append(
                f"  Files scanned: {self.scan.get('scanned_files', 0)}; ebooks: {self.scan.get('ebook_candidates', 0)}; bytes: {self.scan.get('candidate_bytes', 0)}"
            )
            lines.append(
                f"  Assets registered: {self.scan.get('inserted_assets', 0)}; copied: {self.scan.get('copied_assets', 0)}; copies reused: {self.scan.get('reused_copies', 0)}"
            )
        if self.active:
            lines.append("  import folder cancel — stop after current work")
        if self.receipt.get("command_id"):
            lines.append(f"  Command: {self.receipt['command_id']}")
        if self.error:
            lines.append(f"  {self.error}")
        return lines + list(self.messages)

    def cancel(self):
        if self.active:
            self.cancel_requested = True
            self.stage = "Cancelling"

    def close(self):
        """Stop scheduling phases and request cancellation without waiting on worker I/O."""
        self.cancel()
        if self.active and self.receipt:
            try:
                self._resolve()
                if self.job_id:
                    self._command("jobs.cancel", {"job_id": self.job_id})
            except Exception as exc:
                self.error = f"Cancellation unconfirmed: {exc}"
            self.browser.emit(
                "Import detached on close; completed work is retained. "
                f"Receipt: {self.receipt}. {self.error}"
            )
        self.active = False

    def _resolve(self):
        if self.job_id:
            return
        job = self.receipt.get("job_id")
        if not job:
            outcome = self._query(
                "commands.outcome", {"command_id": self.receipt["command_id"]}
            )
            job = outcome.get("job_id")
        if job:
            self.job_id = str(job)
            self.browser.attach_job_output_panel(self.job_id)

    def poll(self):
        if not self.active:
            return
        if self.phase == "refresh":
            # Reconciliation is safe to retry; ingestion itself is never repeated here.
            try:
                result = self._command(
                    "ingest.folder.refresh", {"store_uuid": self.scan.get("store_uuid")}
                )
                self.store_id = result.get("store_id")
                self.browser.notify_write_completed()
                self.changed = True
                self.error = ""
            except Exception as exc:
                self.error = f"Library refresh pending: {exc}"
                return
            if (
                self.cancel_requested
                or self.scan.get("errors")
                or self.metadata == "none"
                or self.scan.get("preview_only")
                or not self.store_id
            ):
                self._finish(
                    "Cancelled"
                    if self.cancel_requested
                    else "Incomplete"
                    if self.scan.get("errors")
                    else "Finished"
                )
            else:
                self.phase = "plan_submit"
            return
        if self.cancel_requested and not self.receipt:
            self._finish("Cancelled")
            return
        if self.phase in ("apply", "plan_submit"):
            try:
                self._advance()
            except Exception as exc:
                self.error = (
                    f"Stopped: {exc}. Inspect reports and Jobs before retrying."
                )
                self._finish("Stopped")
            return
        # Only observation errors are retried. A timeout does not mean a job stopped.
        try:
            self._resolve()
            if not self.job_id:
                return
            if self.cancel_requested and not self.cancel_sent:
                self._command("jobs.cancel", {"job_id": self.job_id})
                self.cancel_sent = True
            job = self._query("jobs.get", {"job_id": self.job_id})["job"]
            self.error = ""
            if job.get("execution") is None:
                return
            execution = self._query(
                "jobs.result", {"job_id": self.job_id, "timeout_s": 0}
            )["execution"]
            self.error = ""
        except Exception as exc:
            self.error = f"Observation pending: {exc}"
            return
        self.receipt = {}
        if not execution.get("ok"):
            self.messages.append(job_failure(self.job_id, execution))
            # A batch whose books all failed still reports each of them, and says
            # nothing about the folders after it.
            tried = execution.get("result") or {}
            if self.phase == "apply_wait" and (
                tried.get("summary", {}).get("outcomes", {}).get("failed")
            ):
                self._applied(tried)
                return
            self.scan["errors"] = ["Worker did not complete"]
            self.phase = "refresh"
            return
        result = execution.get("result") or {}
        if self.phase == "scan":
            self.scan = result
            self.messages.append(
                "  Files registered: " + str(result.get("inserted_assets", 0))
            )
            self.messages.extend(f"  Error: {err}" for err in result.get("errors", []))
            self.phase = "refresh"
        elif self.phase == "apply_wait":
            self._applied(result)
        else:
            self.planned = result
            self.books_planned += int(result.get("summary", {}).get("books", 0))
            self.messages.append(f"  Plan: {result.get('report_path')}")
            self.offset, self.digest = 0, None
            if self.cancel_requested:
                self._finish("Cancelled")
            elif self.metadata == "dry-run":
                self._finish("Review plan ready")
            else:
                self.phase = "apply"
                self.stage = "Adding books"

    def _advance(self):
        if self.phase == "plan_submit":
            self.batch += 1
            self.stage = "Reading metadata"
            self._submit(
                "ingest.metadata.plan",
                {
                    "store_id": self.store_id,
                    "limit": 50 if self.metadata == "stream" else None,
                    "progress_output": True,
                    "after_folder": self.after_folder,
                    "first_index": self.books_planned + 1,
                    "stream": self.name,
                    "batch": self.batch,
                    "label": f"folder metadata batch {self.batch}",
                },
            )
            self.phase = "plan"
            return
        self._submit(
            "ingest.metadata.apply.start",
            {
                "plan_path": self.planned["report_path"],
                "store_id": self.store_id,
                "books_in_result": True,
            },
        )
        self.phase = "apply_wait"

    def _applied(self, applied):
        self.books_created += int(applied.get("summary", {}).get("works_created", 0))
        self.messages.extend(book_line(book) for book in applied.get("books", []))
        self.messages.append(f"  Apply report: {applied.get('report_path')}")
        self.browser.notify_write_completed()
        self.changed = True
        if self.cancel_requested:
            self._finish("Cancelled")
        else:
            skipped = self.planned.get("summary", {}).get("files_skipped", {})
            cursor = self.planned.get("last_folder")
            if cursor is not None and skipped.get("over_limit"):
                if cursor == self.after_folder:
                    raise RuntimeError("Metadata folder cursor did not advance")
                self.after_folder = cursor
                self.phase = "plan_submit"
            else:
                self._finish("Finished")

    def _finish(self, stage):
        self.stage = stage
        self.active = False
        self.browser.emit(
            f"Folder import: {stage}. Books added: {self.books_created}. See activity panel for reports."
        )
