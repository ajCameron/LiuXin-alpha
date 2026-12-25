"""
Check the metadata ingest run log: one flushed JSON line per event, and reader messages kept.

The planner and apply step's use of the log is checked beside their other tests.
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.ingest.embedded_metadata import RunLog, log_path_for
from LiuXin_alpha.ingest.embedded_metadata.run_log import captured_logger, noting_stop


def _lines(path: Path) -> list[dict[str, Any]]:
    """
    Read a run log back.

    Example:
        >>> _lines(tmp_path / "run.log.jsonl")  # doctest: +SKIP
        []


    :param path: Log file.
    :return: One mapping per line.
    """
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]


class _Collect(logging.Handler):
    """
    Keep the records a logger passes to its handlers, standing in for the console.

    Example:
        >>> _Collect().records
        []
    """

    def __init__(self) -> None:
        """
        Start with no records.

        Example:
            >>> _Collect().level
            0


        :return: None.
        """
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        """
        Keep one record.

        Example:
            >>> _Collect().emit(logging.makeLogRecord({}))


        :param record: Log record.
        :return: None.
        """
        self.records.append(record)


def test_each_event_is_on_disk_before_the_log_is_closed(tmp_path: Path) -> None:
    """
    Every event is one JSON line, flushed at once; reopening the log appends.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_run_log.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    path = tmp_path / "logs" / "plan.log.jsonl"
    log = RunLog(path)
    log.write("file_read", file_id=3, seconds=0.25, when=Path("x"))
    # Not closed yet: a killed run must still have left this line.
    assert _lines(path)[0]["event"] == "file_read"
    log.close()
    with RunLog(path) as again:
        again.write("plan_finished")

    lines = _lines(path)
    assert [line["event"] for line in lines] == ["file_read", "plan_finished"]
    assert lines[0]["file_id"] == 3
    assert lines[0]["when"] == "x"
    assert lines[0]["at"].endswith("Z")
    assert log_path_for(tmp_path / "plan.json") == tmp_path / "plan.log.jsonl"


def test_reader_messages_go_to_the_log_with_the_file_being_read(tmp_path: Path) -> None:
    """
    Quiet readers' messages reach the log, with the file and any traceback, not the console.

    CRITICAL still reaches the console; without ``quiet`` the console sees
    everything and the log still keeps a copy.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_run_log.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    logger = logging.getLogger("tests.embedded_metadata.reader")
    console = _Collect()
    logger.addHandler(console)
    logger.propagate = False
    path = tmp_path / "run.log.jsonl"
    try:
        with RunLog(path) as log:
            current = {"file_id": 7, "key": "a/b.epub"}
            with captured_logger(logger.name, log, quiet=True, context=lambda: current):
                try:
                    raise ValueError("no NCX")
                except ValueError:
                    logger.exception("Failed to read %s", "b.epub")
                logger.critical("disk gone")
            with captured_logger(logger.name, log, quiet=False):
                logger.warning("odd date")
        logger.error("after the block")
    finally:
        logger.removeHandler(console)
        logger.propagate = True

    assert [record.getMessage() for record in console.records] == [
        "disk gone",
        "odd date",
        "after the block",
    ]
    lines = _lines(path)
    assert [line["message"] for line in lines] == ["Failed to read b.epub", "odd date"]
    first = lines[0]
    assert (first["event"], first["file_id"], first["key"], first["level"]) == (
        "reader_log",
        7,
        "a/b.epub",
        "ERROR",
    )
    assert "ValueError: no NCX" in first["traceback"]


def test_an_interrupted_run_says_how_far_it_got(tmp_path: Path) -> None:
    """
    Ctrl-C inside a run is logged with the run's progress, then still stops the run.

    Example:
        python -m pytest -q tests/ingest/test_embedded_metadata_run_log.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    path = tmp_path / "run.log.jsonl"
    with RunLog(path) as log, pytest.raises(KeyboardInterrupt):
        with noting_stop(log, "plan_stopped", lambda: {"after_file": 12}):
            raise KeyboardInterrupt
    with RunLog(path) as log:
        with noting_stop(log, "plan_stopped"):
            log.write("plan_finished")

    lines = _lines(path)
    assert [line["event"] for line in lines] == ["plan_stopped", "plan_finished"]
    assert lines[0]["after_file"] == 12
    assert lines[0]["error"] == "KeyboardInterrupt: "
