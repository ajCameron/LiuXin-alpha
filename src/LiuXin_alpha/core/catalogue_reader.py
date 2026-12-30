"""
Keep a reader process beside a Core, and do without it when need be.

A reader only makes Core faster. Whenever it isn't there, is slow to start, refuses or breaks,
``ask`` says so and Core answers by itself, as it does without one. The other side is
``core/reader_process.py``.

Example:
    >>> reader = CatalogueReader("library.sqlite", "SQLite")
    >>> reader.status()["state"], reader.close()
    ('not started', None)
"""

from __future__ import annotations

import queue
import subprocess
import sys
import threading
import time
from collections import deque
from typing import Any, Final

from LiuXin_alpha.utils.logging import default_log

# Seconds for one answer. A reader which takes longer is taken to be stuck. The limit also
# keeps its snapshot from holding up the write-ahead log for ever.
ANSWER_SECONDS = 60.0
# Seconds for a new reader to open the library.
START_SECONDS = 120.0
# After this many failures in this many seconds, do without a reader for as long again.
FAILURES_ALLOWED = 3
FAILURE_SECONDS = 300.0


class Unanswered:
    """
    Stand for having no answer, which None would not.

    Example:
        >>> isinstance(UNANSWERED, Unanswered)
        True
    """


UNANSWERED: Final = Unanswered()


class _Process:
    """
    Hold one reader process and what it says.

    Example:
        >>> process = _Process()  # doctest: +SKIP
    """

    def __init__(self) -> None:
        """
        Start a process, which has yet to be told what to open.

        Example:
            >>> _Process().kill()  # doctest: +SKIP


        :return: None.
        """
        from LiuXin_alpha.core.owner_host import child_environment

        options: dict[str, Any] = (
            {"creationflags": subprocess.CREATE_NO_WINDOW}
            if sys.platform == "win32"
            # Ctrl-C in a terminal is for Core, which then closes its reader.
            else {"start_new_session": True}
        )
        self.child = subprocess.Popen(
            [sys.executable, "-m", "LiuXin_alpha.core.reader_process"],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=child_environment(),
            **options,
        )
        self.answers: queue.SimpleQueue[Any] = queue.SimpleQueue()
        threading.Thread(
            target=self._listen, name="liuxin-reader-answers", daemon=True
        ).start()

    def _listen(self) -> None:
        """
        Pass on every answer, and None once there will be no more.

        Example:
            >>> process._listen()  # doctest: +SKIP


        :return: None when the process has closed its side.
        """
        from LiuXin_alpha.core.reader_process import read_frame

        assert self.child.stdout is not None
        try:
            while (frame := read_frame(self.child.stdout)) is not None:
                self.answers.put(frame)
        except Exception as error:
            default_log.log_exception(
                "A reader process garbled an answer.", error, "INFO"
            )
        finally:
            self.answers.put(None)

    def ask(self, request: object, seconds: float) -> dict[str, Any] | None:
        """
        Send a request and wait for its answer.

        Example:
            >>> process.ask(("browse.works", {}), 60.0)  # doctest: +SKIP


        :param request: What to send.
        :param seconds: How long to wait.
        :return: The answer, or None if there will be none in time.
        """
        from LiuXin_alpha.core.reader_process import write_frame

        assert self.child.stdin is not None
        try:
            write_frame(self.child.stdin, request)
            answer = self.answers.get(timeout=seconds)
        except OSError, ValueError, queue.Empty:
            return None
        return answer if isinstance(answer, dict) else None

    def kill(self) -> None:
        """
        End the process, whatever it is doing. It holds nothing which needs saving.

        Example:
            >>> process.kill()  # doctest: +SKIP


        :return: None once it is gone.
        """
        self.child.kill()
        self.child.wait()
        for stream in (self.child.stdin, self.child.stdout):
            try:
                if stream is not None:
                    stream.close()
            except OSError:
                pass


class CatalogueReader:
    """
    Answer queries about one SQLite library through a reader process.

    It is started when it is first asked, and answers from then on. It does one thing at a
    time, and other callers wait their turn.

    Example:
        >>> reader = CatalogueReader("library.sqlite", "SQLite")
        >>> reader.close()
        >>> reader.ask("browse.works", {}) is UNANSWERED
        True
    """

    def __init__(self, path: str, db_type: str) -> None:
        """
        Remember what to open. Nothing is started yet.

        Example:
            >>> CatalogueReader("library.sqlite", "SQLite").status()["answered"]
            0


        :param path: The library's file.
        :param db_type: Its driver's name.
        :return: None.
        """
        self._options = {"path": path, "db_type": db_type}
        self._turn = threading.Lock()
        self._state = threading.Condition()
        self._process: _Process | None = None
        self._ready = False
        self._starting = False
        self._closed = False
        self._failures: deque[float] = deque(maxlen=FAILURES_ALLOWED)
        self._answered = 0
        self._passed_on = 0
        self._last_reason: str | None = None
        self._last_problem: str | None = None

    def ask(self, name: str, payload: Any) -> Any:
        """
        Answer a query from a version of the library committed no earlier than now.

        Example:
            >>> reader.ask("browse.works", {"limit": 50})  # doctest: +SKIP


        :param name: A route which reader processes know.
        :param payload: Its checked payload.
        :return: The result in wire form, or ``UNANSWERED`` for Core to answer by itself.
        """
        if not self._available():
            return self._pass_on("there was none ready")
        with self._turn:
            with self._state:
                process = self._process if self._ready else None
            if process is None:
                return self._pass_on("there was none ready")
            # The reader opens its snapshot after it gets this, so it sees every write
            # which was acknowledged before the caller asked.
            answer = process.ask((name, payload), ANSWER_SECONDS)
            if answer is not None and "result" in answer:
                self._answered += 1
                return answer["result"]
            if answer is None:
                self._lost(process, "it stopped or took too long", failure=True)
                return self._pass_on("it stopped or took too long")
            reason = str(answer.get("refused"))
            if answer.get("stale"):
                self._lost(process, reason, failure=False)
            return self._pass_on(reason)

    def _pass_on(self, reason: str) -> Unanswered:
        """
        Note that Core has to answer by itself.

        Example:
            >>> reader = CatalogueReader("library.sqlite", "SQLite")
            >>> reader._pass_on("CoreHandlerError") is UNANSWERED
            True


        :param reason: Why, in a few words.
        :return: ``UNANSWERED``.
        """
        with self._state:
            self._passed_on += 1
            self._last_reason = reason
        return UNANSWERED

    def _available(self) -> bool:
        """
        Tell whether there is a reader, and otherwise see to one for next time.

        Example:
            >>> reader._available()  # doctest: +SKIP
            False


        :return: True if it can be asked now.
        """
        with self._state:
            if self._closed or self._ready or self._starting:
                return self._ready and not self._closed
            now = time.monotonic()
            if (
                len(self._failures) == FAILURES_ALLOWED
                and now - self._failures[0] < FAILURE_SECONDS
            ):
                return False
            self._starting = True
        threading.Thread(
            target=self._start, name="liuxin-reader-start", daemon=True
        ).start()
        return False

    def _start(self) -> None:
        """
        Start a process and wait until it has opened the library.

        Example:
            >>> reader._start()  # doctest: +SKIP


        :return: None; whatever goes wrong is noted.
        """
        process = None
        problem = "it could not be started"
        try:
            with self._state:
                if self._closed:
                    return
                process = self._process = _Process()
            answer = process.ask(self._options, START_SECONDS)
            if answer is not None and "ready" in answer:
                with self._state:
                    self._ready = not self._closed
                return
            problem = str((answer or {}).get("failed", "it did not open the library"))
        except Exception as error:
            problem = f"{type(error).__name__}: {error}"
        finally:
            with self._state:
                self._starting = False
                ready = self._ready
                self._state.notify_all()
            if not ready:
                self._lost(process, problem, failure=True)

    def _lost(self, process: _Process | None, problem: str, *, failure: bool) -> None:
        """
        Give up a process. The next request starts another.

        Example:
            >>> reader._lost(process, "it stopped", failure=True)  # doctest: +SKIP


        :param process: The process, if there is one.
        :param problem: What happened.
        :param failure: Whether too many of these should stop us from trying.
        :return: None once it is gone.
        """
        with self._state:
            if self._process is process:
                self._process, self._ready = None, False
            if self._closed:
                failure = False
            if failure:
                self._failures.append(time.monotonic())
                self._last_problem = problem
        if process is not None:
            process.kill()
        if failure:
            default_log.log_exception(
                "A reader process was given up; Core answers by itself.",
                RuntimeError(problem),
                "INFO",
            )

    def wait_until_ready(self, seconds: float = START_SECONDS) -> bool:
        """
        Start a reader if there is none, and wait for it. For tests and measurements.

        Example:
            >>> reader.wait_until_ready(0)  # doctest: +SKIP
            False


        :param seconds: How long to wait.
        :return: True if it can be asked now.
        """
        self._available()
        with self._state:
            self._state.wait_for(lambda: not self._starting, seconds)
            return self._ready

    def status(self) -> dict[str, Any]:
        """
        Say how the reader is doing.

        Example:
            >>> CatalogueReader("library.sqlite", "SQLite").status()["problem"] is None
            True


        :return: Its state and process number, how many answers it gave, how many it left to
            Core and why it last did, and why a process was last given up.
        """
        with self._state:
            state = "not started"
            if self._closed:
                state = "closed"
            elif self._ready:
                state = "ready"
            elif self._starting:
                state = "starting"
            elif self._failures:
                state = "failed"
            return {
                "state": state,
                "process": self._process.child.pid if self._process else None,
                "answered": self._answered,
                "passed_on": self._passed_on,
                "last_reason": self._last_reason,
                "problem": self._last_problem,
            }

    def close(self) -> None:
        """
        End the reader, and don't start another.

        Example:
            >>> CatalogueReader("library.sqlite", "SQLite").close()


        :return: None once its process is gone and has let go of the library.
        """
        with self._state:
            self._closed = True
            process, self._process, self._ready = self._process, None, False
        if process is not None:
            process.kill()
        with self._state:
            self._state.wait_for(lambda: not self._starting)


__all__ = ["UNANSWERED", "CatalogueReader", "Unanswered"]
