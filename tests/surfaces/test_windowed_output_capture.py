"""Diagnostic containment, worker safety and actionable job-failure regressions."""

import io
import logging
import os
import subprocess
import sys
import threading
import time
import warnings
from collections import deque
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from LiuXin_alpha.surfaces.terminal.commands.ingest import IngestDiskCommand
from LiuXin_alpha.surfaces.terminal.commands.sync import _wait_for_job
from LiuXin_alpha.surfaces.terminal.job_failure import job_failure
from LiuXin_alpha.surfaces.terminal.windowed_components.output_capture import (
    OutputCapture,
    StderrCapture,
)
from LiuXin_alpha.surfaces.terminal.windowed_components.workspace_display import (
    wrap_cells,
)
from LiuXin_alpha.surfaces.terminal.windowed_ui import (
    WindowedUiConfig,
    _CursesUiDriver,
)


def test_streams_logging_warnings_and_worker_output_restore(monkeypatch):
    original_out, original_err = io.StringIO(), io.StringIO()
    monkeypatch.setattr(sys, "stdout", original_out)
    monkeypatch.setattr(sys, "stderr", original_err)
    driver = _CursesUiDriver(object(), config=WindowedUiConfig(), history_file=None)
    driver._render = Mock()
    handler = logging.StreamHandler(original_err)
    logger = logging.getLogger("liuxin.capture.regression")
    logger.addHandler(handler)
    late_handler = None
    try:
        with pytest.raises(ValueError), OutputCapture(driver) as capture:
            print("stdout diagnostic")
            print("stderr diagnostic", file=sys.stderr)
            logger.warning("existing handler diagnostic")
            late_handler = logging.StreamHandler()
            logger.addHandler(late_handler)
            with warnings.catch_warnings():
                warnings.simplefilter("always")
                monkeypatch.setattr(
                    warnings,
                    "_showwarnmsg_impl",
                    lambda message: sys.stderr.write(str(message.message) + "\n"),
                )
                warnings.warn("metadata warning", stacklevel=1)
            worker = threading.Thread(
                target=driver.append_output, args=("worker diagnostic",)
            )
            worker.start()
            worker.join()
            driver._render.assert_not_called()
            capture.drain()
            assert "worker diagnostic" in driver._lines
            print("partial", end="")
            raise ValueError("exit")
    finally:
        logger.removeHandler(handler)
        if late_handler is not None:
            logger.removeHandler(late_handler)
    assert sys.stdout is original_out and sys.stderr is original_err
    assert handler.stream is original_err
    assert late_handler is not None and late_handler.stream is original_err
    assert not original_out.getvalue() and not original_err.getvalue()
    text = "\n".join(driver._lines)
    for expected in (
        "stdout diagnostic",
        "stderr diagnostic",
        "existing handler diagnostic",
        "metadata warning",
        "partial",
    ):
        assert expected in text
    assert driver._output_capture is None


def test_capture_bounds_and_split_writes():
    driver = SimpleNamespace(_lines=deque(maxlen=4))
    capture = OutputCapture(driver)
    capture.stdout.write("first")
    capture.stdout.write(" second\n")
    capture.drain()
    assert list(driver._lines) == ["first second"]
    capture.stderr.write("x" * 100000)
    capture.stderr.flush()
    capture.drain()
    assert len(driver._lines) == 4
    assert all(len(line) <= 4096 for line in driver._lines)


@pytest.mark.skipif(os.name != "posix", reason="curses stderr descriptor capture")
def test_native_and_subprocess_stderr_are_captured_and_restored():
    driver = SimpleNamespace(_lines=deque(maxlen=20))
    capture = OutputCapture(driver)
    native = StderrCapture(capture.stderr)
    original = os.dup(2)
    try:
        native.start(SimpleNamespace(fileno=lambda: 2, flush=lambda: None))
        os.write(2, b"native warning\n")
        subprocess.run(
            [sys.executable, "-c", "import os; os.write(2, b'child warning\\n')"],
            check=True,
        )
        deadline = time.monotonic() + 3
        while time.monotonic() < deadline:
            capture.drain()
            if "child warning" in driver._lines:
                break
            time.sleep(0.01)
    finally:
        native.close()
        assert os.fstat(2) == os.fstat(original)
        os.close(original)
    assert "native warning" in driver._lines
    assert "child warning" in driver._lines


@pytest.mark.parametrize("command", ["disk", "metadata"])
def test_foreground_job_failure_includes_traceback_and_log(command):
    browser = Mock()
    failure = {
        "execution": {
            "ok": False,
            "traceback": "Traceback:\nFileNotFoundError: /missing/books",
            "log_path": "/tmp/job.log",
        }
    }
    browser.execute_core_command.return_value = {"job_id": "job-42"}
    browser.execute_core_query.side_effect = (
        [failure] if command == "disk" else [{"job": {"state": "failed"}}, failure]
    )
    with pytest.raises(RuntimeError) as error:
        if command == "disk":
            IngestDiskCommand().execute(browser, ["/missing/books"])
        else:
            _wait_for_job(browser, "job-42")
    message = str(error.value)
    assert "Job job-42 failed" in message
    assert "FileNotFoundError: /missing/books" in message
    assert "/tmp/job.log" in message
    assert "jobs show job-42 --traceback" in message


@pytest.mark.parametrize(
    "execution, expected",
    [
        ({}, "no error details"),
        ({"error": "legacy error"}, "legacy error"),
        ({"timed_out": True}, "timed out"),
        ({"aborted": True}, "aborted"),
    ],
)
def test_failure_fallbacks(execution, expected):
    assert expected in job_failure("job-1", execution)


def test_console_wrap_preserves_wide_text_and_blanks():
    assert wrap_cells(["失敗: /books/missing", ""], 6) == [
        "失敗: ",
        "/books",
        "/missi",
        "ng",
        "",
    ]
