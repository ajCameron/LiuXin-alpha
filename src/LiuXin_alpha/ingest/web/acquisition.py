"""Stage complete HTTP objects, then copy them into a Store and have them recorded."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Callable
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit, urlunsplit
from uuid import UUID

from LiuXin_alpha.ingest.web.budget import WebBudget
from LiuXin_alpha.ingest.web.models import WebIngestLimitError, WebIngestOptions
from LiuXin_alpha.ingest.web.repository import now_ms
from LiuXin_alpha.ingest.web.staging import WebStaging
from LiuXin_alpha.ingest.web.transport import SiteTransport
from LiuXin_alpha.storage.api import Digest, StoreAlreadyExists, StoreAPI
from LiuXin_alpha.storage.copies import inspect_copy
from LiuXin_alpha.storage.drivers.http import HttpStorageDriver
from LiuXin_alpha.storage.operation_context import checked_reader


class WebAcquisition:
    """Download files one by one, without downloading again what an earlier attempt has."""

    def __init__(
        self,
        *,
        step: Callable[..., dict[str, Any]],
        destination: StoreAPI,
        run_id: str,
        options: WebIngestOptions,
        staging: WebStaging,
        budget: WebBudget,
        transport: SiteTransport,
        received: Callable[[], int],
    ) -> None:
        self.step, self.destination = step, destination
        self.options, self.staging, self.budget = options, staging, budget
        self.transport, self.received = transport, received
        # The HTTP driver's root is a directory address space. Keep the origin
        # here so a directly selected book URL is representable too; transport
        # still enforces the operator's narrower path scope before each request.
        root = urlsplit(options.root_url)
        self.driver = HttpStorageDriver(
            urlunsplit((root.scheme, root.netloc, "/", "", "")),
            address_space_uuid=UUID(run_id),
            request_opener=transport.open,
            timeout_s=options.timeout_s,
        )

    def acquire(self, candidate: dict[str, Any]) -> tuple[dict[str, Any], bool]:
        """Return the captured receipt and whether it was already complete in this run."""
        identity = candidate["remote_file_id"]
        # Only a run which is continued knows more of a file than its address.
        state = candidate.get("web_ingest_item_state")
        if state == "downloaded":
            self.staging.discard(identity)
            return json.loads(candidate["web_ingest_item_receipt_json"]), True
        if state == "staged":
            receipt = json.loads(candidate["web_ingest_item_receipt_json"])
            self.staging.verify(
                identity, size=receipt["size_bytes"], sha256=receipt["sha256"]
            )
        else:
            receipt = self._download(candidate)
        return self._publish(candidate, receipt), False

    def _download(self, candidate: dict[str, Any]) -> dict[str, Any]:
        """Hash observed bytes, reject truncation/limits, and retain only a complete object."""
        identity, url = candidate["remote_file_id"], candidate["remote_file_url"]
        self.budget.capacity(self.staging.root, self.destination, staged_bytes=0)
        self.staging.discard(identity, partial=True)
        self.staging.discard(identity)
        path = self.staging.path(identity, partial=True)
        digest = hashlib.sha256()
        size = 0
        consumed = self.received()
        if consumed >= self.options.max_total_bytes:
            raise WebIngestLimitError(
                "web ingest reached its total download byte limit"
            )
        try:
            address = self.driver.object_address_from_uri(url)
            with self.driver.open_read(address) as source, path.open("xb") as target:
                evidence = dict(self.transport.last_response)
                self._check_declared_size(evidence)
                # One underlying read preserves short prefixes before a later
                # EOF error, so failed transfers still consume the run budget.
                read_chunk = getattr(source, "read1", source.read)
                while True:
                    self.budget.tick()
                    chunk = read_chunk(
                        min(
                            1024 * 1024,
                            self.options.max_file_bytes - size + 1,
                            self.options.max_total_bytes - consumed + 1,
                        )
                    )
                    if not chunk:
                        break
                    consumed = self.budget.receive(len(chunk), object_bytes=size)
                    self.budget.capacity(
                        self.staging.root,
                        self.destination,
                        staged_bytes=size,
                        incoming=len(chunk),
                    )
                    target.write(chunk)
                    digest.update(chunk)
                    size += len(chunk)
                target.flush()
                os.fsync(target.fileno())
            receipt = {
                **evidence,
                "remote_file_id": identity,
                "source_url": url,
                "referrer": candidate.get("remote_file_referrer"),
                "root_url": self.options.root_url,
                "retrieved_at": now_ms(),
                "size_bytes": size,
                "sha256": digest.hexdigest(),
            }
            os.replace(path, self.staging.path(identity))
            self.step("web.staged", remote_id=identity, receipt=receipt)
            return receipt
        finally:
            self.staging.discard(identity, partial=True)

    def _check_declared_size(self, evidence: dict[str, Any]) -> None:
        """Reject oversize declarations before reading a body; streamed limits remain authoritative."""
        length = evidence.get("content_length")
        if length is not None:
            size = int(length)
            if size < 0 or size > self.options.max_file_bytes:
                raise WebIngestLimitError(
                    "declared file size exceeds the per-file download limit"
                )
            if size + self.received() > self.options.max_total_bytes:
                raise WebIngestLimitError(
                    "declared file size exceeds the remaining download budget"
                )
            self.budget.capacity(self.staging.root, self.destination, staged_bytes=size)

    def _publish(
        self, candidate: dict[str, Any], receipt: dict[str, Any]
    ) -> dict[str, Any]:
        """Put a downloaded file in the Store, read it back, and have it recorded.

        Bytes which an interrupted attempt left behind are found at the same address, and
        used if they match.
        """
        identity = candidate["remote_file_id"]
        path = self.staging.verify(
            identity, size=receipt["size_bytes"], sha256=receipt["sha256"]
        )
        self.budget.capacity(
            self.staging.root, self.destination, staged_bytes=receipt["size_bytes"]
        )
        plan = self.step("web.copy.plan", remote_id=identity)
        captured = self._record(identity, plan, receipt) if plan["exists"] else None
        if captured is None:
            if plan["exists"]:
                # That copy is now known to be bad, so there is another place for this.
                plan = self.step("web.copy.plan", remote_id=identity)
                if plan["exists"]:
                    raise ValueError("An existing managed copy could not be verified")
            self._put(path, plan["copy_key"], receipt)
            captured = self._record(identity, plan, receipt)
            assert captured is not None  # Anything but a good new copy is an error.
        self.staging.discard(identity)
        return captured

    def _put(self, path: Path, key: str, receipt: dict[str, Any]) -> None:
        """Copy a complete download to its address, unless there is something already."""
        with path.open("rb") as stream:
            try:
                self.destination.put(
                    self.destination.location(key),
                    checked_reader(stream),
                    expected_size=receipt["size_bytes"],
                    expected_digest=Digest("sha256", receipt["sha256"]),
                )
            except StoreAlreadyExists:
                pass  # Reading it back decides.

    def _record(
        self, identity: str, plan: dict[str, Any], receipt: dict[str, Any]
    ) -> dict[str, Any] | None:
        """Read a copy back and have the finding recorded. None means an older copy is bad."""
        found = inspect_copy(
            self.destination,
            plan["copy_key"],
            size=receipt["size_bytes"],
            sha256=receipt["sha256"],
        )
        if found["state"] != "verified" and not plan["exists"]:
            raise ValueError(f"Managed copy did not verify: {found['problem']}")
        captured: dict[str, Any] | None = self.step(
            "web.copy.record", remote_id=identity, found=found
        )["receipt"]
        return captured
