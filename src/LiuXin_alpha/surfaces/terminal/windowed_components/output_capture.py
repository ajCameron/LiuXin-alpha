"""Contain diagnostic output during curses sessions without drawing from workers."""

from __future__ import annotations

import io
import logging
import os
import select
import sys
import threading
from collections import deque
from contextlib import ExitStack, redirect_stderr, redirect_stdout
from typing import Any

STREAM_ERRORS = (AttributeError, OSError, ValueError)


class ConsoleStream(io.TextIOBase):
    """Accumulate bounded lines; only the UI thread drains them into its console."""

    encoding = "utf-8"

    def __init__(self, capture: OutputCapture) -> None:
        self.capture = capture
        self.pending = ""

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        with self.capture.lock:
            for fragment in text.splitlines(keepends=True):
                self.pending += fragment
                while len(self.pending) > 4096:
                    self.capture.lines.append(self.pending[:4096])
                    self.pending = self.pending[4096:]
                if self.pending.endswith(("\n", "\r")):
                    self.capture.lines.append(self.pending.rstrip("\r\n"))
                    self.pending = ""
        return len(text)

    def flush(self) -> None:
        with self.capture.lock:
            if self.pending:
                self.capture.lines.append(self.pending)
                self.pending = ""


class StderrCapture:
    """Catch native and inherited subprocess stderr, leaving curses stdout alone."""

    def __init__(self, stream: ConsoleStream) -> None:
        self.stream = stream
        self.saved: int | None = None
        self.stopping = threading.Event()

    def start(self, original: Any) -> None:
        try:
            if original.fileno() != 2:
                return
        except STREAM_ERRORS:
            return
        original.flush()
        self.saved = os.dup(2)
        self.reader, writer = os.pipe()
        os.dup2(writer, 2)
        os.close(writer)
        self.thread = threading.Thread(target=self._read, daemon=True)
        self.thread.start()

    def _read(self) -> None:
        import codecs

        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        while True:
            ready, _, _ = select.select([self.reader], [], [], 0.05)
            if ready:
                data = os.read(self.reader, 65536)
                if not data:
                    break
                self.stream.write(decoder.decode(data))
            if self.stopping.is_set():
                break
        self.stream.write(decoder.decode(b"", final=True))

    def close(self) -> None:
        if self.saved is None:
            return
        os.dup2(self.saved, 2)
        os.close(self.saved)
        self.stopping.set()
        self.thread.join()
        os.close(self.reader)
        self.saved = None


class OutputCapture:
    """Temporarily route Python output, terminal logging and stderr to a queue."""

    def __init__(self, driver: Any) -> None:
        self.driver = driver
        self.owner = threading.get_ident()
        self.lock = threading.Lock()
        self.lines: deque[str] = deque(maxlen=driver._lines.maxlen)
        self.stdout = ConsoleStream(self)
        self.stderr = ConsoleStream(self)
        self.native = StderrCapture(self.stderr)
        self.stack = ExitStack()

    def __enter__(self) -> OutputCapture:
        try:
            return self._start()
        except BaseException:
            self.stack.close()
            raise

    def _start(self) -> OutputCapture:
        self.original_stdout, self.original_stderr = sys.stdout, sys.stderr
        originals = (sys.stdout, sys.stderr, sys.__stdout__, sys.__stderr__)
        self.native.start(sys.stderr)
        self.stack.callback(self.native.close)
        self.stack.enter_context(redirect_stdout(self.stdout))
        self.stack.enter_context(redirect_stderr(self.stderr))
        loggers = [logging.getLogger(), *logging.Logger.manager.loggerDict.values()]
        handlers = {logging.lastResort}
        for logger in loggers:
            if isinstance(logger, logging.Logger):
                handlers.update(logger.handlers)
        for handler in handlers:
            if isinstance(handler, logging.StreamHandler) and any(
                handler.stream is original for original in originals
            ):
                original = handler.stream
                handler.setStream(self.stderr)
                self.stack.callback(handler.setStream, original)
        self.driver._output_capture = self
        return self

    def drain(self) -> None:
        if threading.get_ident() != self.owner:
            return
        with self.lock:
            self.driver._lines.extend(self.lines)
            self.lines.clear()

    def __exit__(self, *exception: object) -> None:
        try:
            self.stack.close()
        finally:
            loggers = [logging.getLogger(), *logging.Logger.manager.loggerDict.values()]
            for logger in loggers:
                if isinstance(logger, logging.Logger):
                    for handler in logger.handlers:
                        self._restore_new_handler(handler)
            self.stdout.flush()
            self.stderr.flush()
            self.drain()
            self.driver._output_capture = None

    def _restore_new_handler(self, handler: logging.Handler) -> None:
        if not isinstance(handler, logging.StreamHandler):
            return
        if handler.stream is self.stdout:
            handler.setStream(self.original_stdout)
        elif handler.stream is self.stderr:
            handler.setStream(self.original_stderr)
