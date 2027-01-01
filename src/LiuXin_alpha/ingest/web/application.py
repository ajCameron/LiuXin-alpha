"""Compose bounded web discovery, durable observations and optional managed acquisition.

This never opens the catalogue. What it needs from there are the steps in ``steps.py``,
which the catalogue's owner runs, and the loan of the Store which gets the files.
"""

from __future__ import annotations

import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID

from LiuXin_alpha.ingest.sources.html_common import (
    is_within_root_scope,
    normalize_http_url,
)
from LiuXin_alpha.ingest.sources.native_html import (
    NativeHtmlBackendOptions,
    NativeHtmlDiscoverySource,
)
from LiuXin_alpha.ingest.sources.wget_html import (
    WgetBackendOptions,
    WgetHtmlDiscoverySource,
)
from LiuXin_alpha.ingest.web.acquisition import WebAcquisition
from LiuXin_alpha.ingest.web.budget import WebBudget
from LiuXin_alpha.ingest.web.models import (
    WebIngestLimitError,
    WebIngestOptions,
    WebIngestReport,
    WebRunBusyError,
)
from LiuXin_alpha.ingest.web.repository import remote_identity
from LiuXin_alpha.ingest.web.staging import WebStaging
from LiuXin_alpha.ingest.web.transport import SiteTransport

# Links are recorded this many at a time, or after this long, so that a crawl which is cut
# off loses few. Received bytes are saved in the same way.
LINKS_AT_ONCE = 10
LINKS_WAIT_SECONDS = 2.0
SAVE_BYTES = 4 * 1024 * 1024
SAVE_SECONDS = 2.0
HEARTBEAT_SECONDS = 10.0


class Work(Protocol):
    """What a run asks of the catalogue's owner; see ``core/claimed_work.py``."""

    def step(self, name: str, **arguments: Any) -> dict[str, Any]:
        """Run one of the steps in ``ingest/web/steps.py``."""
        ...

    def store(self, store_ref: UUID) -> Any:
        """Borrow a Store for the contents of its files."""

    def checkpoint(self) -> None:
        """Stop here if the job was cancelled or has run out of time."""


class WebIngestApplication:
    """Crawl and download for one run, and have the catalogue's owner record it."""

    def __init__(self, work: Work) -> None:
        self.work = work
        begun = work.step("web.begin")
        self.options = WebIngestOptions.from_mapping(begun["options"])
        self.run_id: str | None = begun["run_id"]
        self.claim: str | None = begun["claim"]
        self.resuming = bool(begun.get("resuming"))
        self.discovered = bool(begun.get("discovered"))
        self.received = self._saved_bytes = int(begun.get("received", 0))
        self._saved_at = time.monotonic()
        self._links: list[dict[str, Any]] = []
        self._links_since = 0.0
        self.budget = WebBudget(self.options, self._tick, self._charge)
        self.transport = SiteTransport(self.options, self.budget)
        self.report = WebIngestReport(
            self.run_id, self.options.root_url, self.options.mode
        )
        self.candidates: dict[str, dict[str, Any]] = {}

    def _step(self, name: str, **arguments: Any) -> dict[str, Any]:
        """Run a step for this run, which has to be claimed by this worker still."""
        return self.work.step(name, run_id=self.run_id, claim=self.claim, **arguments)

    def _tick(self) -> None:
        """Notice being cancelled, and keep the claim alive during slow network requests."""
        self.work.checkpoint()
        if self.run_id is None:
            return
        if self._links and time.monotonic() - self._links_since >= LINKS_WAIT_SECONDS:
            self._record_links()
        if time.monotonic() - self._saved_at >= HEARTBEAT_SECONDS:
            self._save_progress()

    def _save_progress(self) -> None:
        self._step("web.progress", received=self.received)
        self._saved_bytes, self._saved_at = self.received, time.monotonic()

    def _charge(self, count: int) -> int:
        """Count received bytes against the run's limit, whether or not they are kept.

        The total is saved every few megabytes and after each file, so it lasts across
        attempts. Only a crash can lose the last few of them.
        """
        self.received += count
        if self.received > self.options.max_total_bytes:
            self._save_progress()
            raise WebIngestLimitError(
                "web ingest reached its total download byte limit"
            )
        if (
            self.received - self._saved_bytes >= SAVE_BYTES
            or time.monotonic() - self._saved_at >= SAVE_SECONDS
        ):
            self._save_progress()
        return self.received

    def run(self) -> WebIngestReport:
        """Retain partial observations and failures; never label them a complete site inventory."""
        try:
            selection_complete = self._collect_bounded()
            self.report.registered_files = len(self.candidates)
            if self.options.dry_run:
                self.report.files = [
                    {"url": url, "status": "candidate"} for url in self.candidates
                ]
            elif self.options.mode == "download":
                self._acquire()
            else:
                self.report.files = [
                    {
                        "url": url,
                        "remote_file_id": row["remote_file_id"],
                        "status": "registered",
                        "content_verified": False,
                    }
                    for url, row in self.candidates.items()
                ]
            self.report.status = "partial" if self.report.errors else "complete"
            if not selection_complete:
                self.report.status = "limited"
        except WebIngestLimitError as error:
            self.report.status = "limited"
            self.report.errors.append(str(error))
        except WebRunBusyError:
            raise
        except Exception as error:
            self.report.status = "failed"
            self.report.errors.append(str(error))
        except BaseException:
            self.report.status = "interrupted"
            raise
        finally:
            self.report.registered_files = len(self.candidates)
            if self.run_id is not None:
                self._save_progress()
                self.report.downloaded_bytes = self.received
                self._step("web.finish", report=self.report.to_dict())
        return self.report

    def _collect_bounded(self) -> bool:
        """Keep a full selection usable when a further candidate reaches its ceiling."""
        try:
            try:
                self._collect()
            finally:
                # Also after a failed crawl, whose links are worth keeping.
                self._record_links()
        except WebIngestLimitError as error:
            self.report.errors.append(str(error))
            return False
        if self.run_id is not None and not self.discovered and not self.report.errors:
            self._step("web.discovered")
        return True

    def _consider(self, url: str, referrer: str | None = None) -> None:
        """Record only normalized, selected links; leave hashes and byte identities unknown."""
        self.budget.tick()
        normalized = normalize_http_url(url)
        if (
            normalized is None
            or normalized in self.candidates
            or not self.options.accepts(normalized)
        ):
            return
        if not is_within_root_scope(
            self.options.root_url, normalized, span_hosts=False, no_parent=True
        ):
            return
        if len(self.candidates) >= self.options.max_files:
            raise WebIngestLimitError("web ingest reached its selected-file limit")
        self.candidates[normalized] = {
            "remote_file_id": remote_identity(self.options.root_url, normalized),
            "remote_file_url": normalized,
            "remote_file_referrer": referrer,
        }
        if self.run_id is None:
            return
        if not self._links:
            self._links_since = time.monotonic()
        self._links.append({"url": normalized, "referrer": referrer})
        if len(self._links) >= LINKS_AT_ONCE:
            self._record_links()

    def _record_links(self) -> None:
        """Have the links which were just found recorded and selected."""
        links, self._links = self._links, []
        if links:
            self._step("web.select", links=links)

    def _select(self, candidate: dict[str, Any]) -> bool:
        """Select a stored observation without pretending it was seen again on the website."""
        url = candidate["remote_file_url"]
        if url in self.candidates or not self.options.accepts(url):
            return False
        if len(self.candidates) >= self.options.max_files:
            raise WebIngestLimitError("web ingest reached its selected-file limit")
        self.candidates[url] = candidate
        return True

    def _pages(self, name: str, **arguments: Any) -> Iterator[list[dict[str, Any]]]:
        """Read a list from the owner, which gives a few hundred at a time."""
        after, more = "", True
        while more:
            self.budget.tick()
            answer = self.work.step(name, after=after, **arguments)
            files, more = answer["files"], answer["more"]
            if files:
                after = files[-1]["remote_file_url"]
                yield files

    def _observation(self, details: dict[str, object]) -> None:
        """Capture the referring page where the discovery backend supplies one."""
        if details.get("accepted"):
            referrer = details.get("referrer")
            self._consider(
                str(details["url"]), None if referrer is None else str(referrer)
            )

    def _collect(self) -> None:
        """Reuse recorded candidates on request, otherwise crawl with the existing adapters."""
        if self.resuming:
            for files in self._pages(
                "web.selected", run_id=self.run_id, claim=self.claim
            ):
                for candidate in files:
                    self._select(candidate)
            if self.discovered:
                return
        self._discover()

    def _choose_recorded(self) -> None:
        """Select what earlier runs recorded, as far as the limit allows."""
        for files in self._pages("web.known", root_url=self.options.root_url):
            chosen: list[str] = []
            try:
                for candidate in files:
                    if self._select(candidate):
                        chosen.append(candidate["remote_file_id"])
            finally:
                for start in range(0, len(chosen) if self.run_id else 0, LINKS_AT_ONCE):
                    self._step(
                        "web.choose", remote_ids=chosen[start : start + LINKS_AT_ONCE]
                    )

    def _discover(self) -> None:
        """Choose current catalogue observations or a fresh bounded crawl."""
        if self.options.registered_only:
            self._choose_recorded()
            return
        if self.options.accepts(self.options.root_url):
            self._consider(self.options.root_url)
            return
        if self.options.crawler == "native":
            source = NativeHtmlDiscoverySource(
                self.options.root_url,
                options=NativeHtmlBackendOptions(
                    max_depth=self.options.max_depth,
                    max_pages=self.options.max_pages,
                    max_observed_urls=self.options.max_observed_urls,
                    max_html_bytes=self.options.max_html_bytes,
                    timeout_s=self.options.timeout_s,
                    max_http_requests_per_hour=0,
                    respect_robots=False,
                    strict_callbacks=True,
                ),
                request_opener=self.transport.open,
            )
            self._walk(source)
            self.report.errors.extend(source.last_errors)
        else:
            self._walk_wget()

    def _walk(self, source: Any) -> None:
        """Persist observations during enumeration so later crawl failure retains prior progress."""
        for url in source.discover_urls(
            force=True,
            observed_url_callback=self._observation,
            discovered_url_callback=self._consider,
            log_line_callback=lambda line: self.budget.tick(),
        ):
            self._consider(url)

    def _walk_wget(self) -> None:
        """Keep any wget navigation scratch in an owned temporary directory."""
        with tempfile.TemporaryDirectory(prefix="liuxin-web-spider-") as scratch:
            source = WgetHtmlDiscoverySource(
                self.options.root_url,
                options=WgetBackendOptions(
                    max_depth=self.options.max_depth,
                    max_observed_urls=self.options.max_observed_urls,
                    timeout_s=max(1.0, self.budget.deadline - time.monotonic()),
                    max_http_requests_per_hour=self.options.requests_per_hour,
                    respect_robots=self.options.respect_robots,
                    user_agent=self.options.user_agent,
                    strict_callbacks=True,
                    wget_args=(
                        "--no-config",
                        "--directory-prefix=" + scratch,
                        "--timeout=" + str(self.options.timeout_s),
                        "--tries=1",
                    ),
                ),
            )
            self._walk(source)

    def _acquire(self) -> None:
        """Acquire selected objects independently, keeping completed publication retryable."""
        if not self.options.state_directory:
            raise ValueError(
                "download mode requires a state_directory for owned staging"
            )
        assert self.run_id is not None and self.options.destination is not None
        destination = self.work.store(UUID(self.options.destination))
        destination.startup()
        acquisition = WebAcquisition(
            step=self._step,
            destination=destination,
            run_id=self.run_id,
            options=self.options,
            staging=WebStaging(Path(self.options.state_directory), self.run_id),
            budget=self.budget,
            transport=self.transport,
            received=lambda: self.received,
        )
        for candidate in self.candidates.values():
            self.budget.tick()
            try:
                receipt, reused = acquisition.acquire(candidate)
            except WebIngestLimitError, WebRunBusyError:
                raise
            except Exception as error:
                self._record_failure(candidate, error)
                continue
            self.report.files.append(
                {**receipt, "status": "downloaded", "already_completed": reused}
            )
            if reused:
                self.report.already_completed += 1
            else:
                self.report.downloaded_files += 1
                self.report.assets_created += int(receipt["asset_created"])
                self.report.replicas_created += int(receipt["replica_created"])

    def _record_failure(self, candidate: dict[str, Any], error: Exception) -> None:
        """Preserve complete staging after publication errors, and make transfer failures visible."""
        self._step(
            "web.failed", remote_id=candidate["remote_file_id"], error=str(error)
        )
        self.report.errors.append(f"{candidate['remote_file_url']}: {error}")
        self.report.files.append(
            {
                "url": candidate["remote_file_url"],
                "status": "failed",
                "error": str(error),
            }
        )
