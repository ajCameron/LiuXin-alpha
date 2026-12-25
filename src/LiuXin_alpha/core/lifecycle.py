"""Coordinate admission and a single observable, bounded-wait teardown."""

from __future__ import annotations

import logging
import math
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from LiuXin_alpha.core.errors import CoreShutdownError

CONTROL_OPERATIONS = frozenset(
    {
        "health.live",
        "health.ready",
        "shutdown",
        "shutdown.status",
        "jobs.cancel",
        "owner.info",
        "owner.session",
    }
)


class Lifecycle:
    """Retain completion and failures without retrying non-idempotent closers."""

    def __init__(self) -> None:
        self.condition = threading.Condition(threading.RLock())
        self.state = "RUNNING"
        self.phase = "running"
        self.active = 0
        self.failure: BaseException | None = None
        self.thread: threading.Thread | None = None
        self.ownership_lost = False
        self._local = threading.local()
        self.worker_operations: set[str] = set()

    @property
    def depth(self) -> int:
        """Count the admitted operations already on this thread's call stack."""
        return getattr(self._local, "depth", 0)

    def status(self) -> dict[str, Any]:
        with self.condition:
            return {
                "state": self.state,
                "phase": self.phase,
                "active_requests": self.active,
                "ownership_lost": self.ownership_lost,
                "errors": [] if self.failure is None else [type(self.failure).__name__],
            }

    def set_phase(self, phase: str) -> None:
        with self.condition:
            self.phase = phase
            self.condition.notify_all()

    def check_admission(self, name: str) -> None:
        # A nested call belongs to an operation which teardown already waits for.
        # Refusing it would stop that operation halfway.
        if self.depth > 1:
            return
        with self.condition:
            if name == "jobs.cancel" and (
                self.state in {"CLOSED", "FAILED"}
                or self.phase in {"requests", "resources", "events", "ownership"}
            ):
                raise CoreShutdownError(
                    "Job services are closing.", details=self.status()
                )
            if name in CONTROL_OPERATIONS:
                return
            if self.state == "RUNNING":
                return
            if (
                self.state == "DRAINING"
                and self.phase == "workers"
                and name in self.worker_operations
            ):
                return
            raise CoreShutdownError(
                "Core is draining or closed.", details=self.status()
            )

    @contextmanager
    def admission(self, name: str) -> Iterator[None]:
        if name in CONTROL_OPERATIONS and name != "jobs.cancel":
            yield
            return
        depth = self.depth
        with self.condition:
            if not depth:
                self.check_admission(name)
            self.active += 1
        self._local.depth = depth + 1
        try:
            yield
        finally:
            self._local.depth = depth
            with self.condition:
                self.active -= 1
                self.condition.notify_all()

    def drain(self) -> None:
        with self.condition:
            self.phase = "requests"
            while self.active:
                self.condition.wait()

    def shutdown(self, cleanup: Callable[[], None], timeout_seconds: float) -> int:
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(timeout_seconds)
            or timeout_seconds < 0
        ):
            raise ValueError("timeout_seconds must be a finite nonnegative number")
        if self.depth:
            # Teardown waits for the operation making this call, so waiting here
            # could only use up the timeout. It completes once the caller returns.
            timeout_seconds = 0
        with self.condition:
            if self.state == "RUNNING":
                self.state, self.phase = "DRAINING", "workers"
                self.thread = threading.Thread(
                    target=self._finish,
                    args=(cleanup,),
                    name="core-shutdown",
                    daemon=True,
                )
                try:
                    self.thread.start()
                except BaseException as error:
                    self.failure = error
                    self.state = "FAILED"
                    self.condition.notify_all()
            completed = self.condition.wait_for(
                lambda: self.state in {"CLOSED", "FAILED"}, timeout=timeout_seconds
            )
            if not completed:
                raise CoreShutdownError(
                    "Core shutdown is still draining; ownership is retained.",
                    code="shutdown_timeout",
                    details=self.status(),
                )
            if self.failure is not None:
                raise CoreShutdownError(
                    "Core cleanup failed; inspect the original failure before restarting.",
                    code="shutdown_failed",
                    details=self.status(),
                ) from self.failure
            return 0

    def _finish(self, cleanup: Callable[[], None]) -> None:
        try:
            cleanup()
        except BaseException as error:
            logging.getLogger(__name__).exception("Core runtime cleanup failed")
            with self.condition:
                self.failure = error
                self.state = "FAILED"
                self.condition.notify_all()
        else:
            with self.condition:
                self.state, self.phase = "CLOSED", "closed"
                self.condition.notify_all()
