"""
Keep a line-by-line log of one metadata plan or apply run, beside its report.

Each line is one JSON object with the time (``at``, UTC) and an ``event`` name,
written and flushed as it happens, so a run that is killed part way still
leaves a record of everything it finished. A dry run logs every file it reads,
with how long the read took, and the messages the file readers logged while
reading it. An apply logs every book as soon as its transaction has finished,
with how long it took. The plan and the apply report stay the documents to
review; the log says what happened, in order.

Lines are flushed to the operating system, not synced to disk: they survive the
process being killed, but not the machine losing power.
"""

from __future__ import annotations

import json
import logging
import traceback
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import Any, Self

LOG_SUFFIX = ".log.jsonl"
# Readers log whole tracebacks; keep each one readable in a line-per-event log.
TRACEBACK_LIMIT = 4000


class RunLog:
    """
    Append one JSON object per line to a run's log file, flushing each line.

    Example:
        >>> with RunLog(tmp_path / "run.log.jsonl") as log:  # doctest: +SKIP
        ...     log.write("file_read", file_id=3, outcome="read", seconds=0.012)
    """

    def __init__(self, path: str | Path) -> None:
        """
        Open (or continue) the log file, creating its folder if needed.

        Example:
            >>> RunLog(tmp_path / "run.log.jsonl").path.name  # doctest: +SKIP
            'run.log.jsonl'


        :param path: Log file; an existing file is appended to.
        :return: None.
        """
        target = Path(path).expanduser()
        target.parent.mkdir(parents=True, exist_ok=True)
        self._path = target.resolve()
        self._stream = target.open("a", encoding="utf-8")

    @property
    def path(self) -> Path:
        """
        Return where the log is written.

        Example:
            >>> RunLog(tmp_path / "a.log.jsonl").path.is_absolute()  # doctest: +SKIP
            True


        :return: The resolved log file path.
        """
        return self._path

    def write(self, event: str, **fields: Any) -> None:
        """
        Append one event and flush it.

        Values JSON cannot hold are written as text, so a log line never stops
        a run.

        Example:
            >>> log.write("book", index=1, outcome="created")  # doctest: +SKIP


        :param event: Event name, such as ``file_read`` or ``book``.
        :param fields: The event's values.
        :return: None.
        """
        record = {"at": _now(), "event": event, **fields}
        line = json.dumps(record, ensure_ascii=False, default=str)
        self._stream.write(line + "\n")
        self._stream.flush()

    def close(self) -> None:
        """
        Close the log file; later writes raise.

        Example:
            >>> log.close()  # doctest: +SKIP


        :return: None.
        """
        self._stream.close()

    def __enter__(self) -> Self:
        """
        Use the log as a context manager that closes it on exit.

        Example:
            >>> with RunLog(tmp_path / "a.log.jsonl") as log:  # doctest: +SKIP
            ...     pass


        :return: This log.
        """
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """
        Close the log, whatever ended the block.

        Example:
            >>> log.__exit__(None, None, None)  # doctest: +SKIP


        :param exc_type: Exception type, if any.
        :param exc: Exception, if any.
        :param tb: Traceback, if any.
        :return: None; exceptions propagate.
        """
        self.close()


def log_path_for(report_path: str | Path) -> Path:
    """
    Name a run's log after the plan or report it accompanies.

    Example:
        >>> log_path_for("/lib/ingest-plans/metadata-plan-store-3-20261209T170000Z.json").name
        'metadata-plan-store-3-20261209T170000Z.log.jsonl'
        >>> log_path_for("/s/batch-0007.applied-20261209T170000Z.json").name
        'batch-0007.applied-20261209T170000Z.log.jsonl'


    :param report_path: The plan or apply report path.
    :return: A ``.log.jsonl`` file beside it.
    """
    path = Path(report_path).expanduser()
    return path.with_name(f"{path.stem}{LOG_SUFFIX}")


@contextmanager
def captured_logger(
    name: str,
    log: RunLog | None,
    *,
    quiet: bool,
    context: Callable[[], Mapping[str, Any]] = dict,
) -> Iterator[None]:
    """
    Copy a logger's records into the run log, keeping them off the console when quiet.

    Each record below CRITICAL is written as a ``reader_log`` event carrying
    ``context()`` (the file being read) and is then dropped if ``quiet``.
    CRITICAL records always reach the console. With neither a log nor
    ``quiet`` the logger is left alone.

    Example:
        >>> with captured_logger("example", None, quiet=True):
        ...     logging.getLogger("example").error("hidden")


    :param name: Logger name.
    :param log: Run log to write to, or None.
    :param quiet: Whether to keep records below CRITICAL off the console.
    :param context: Callable returning fields describing the current work.
    :return: Context manager; the filter is removed on exit.
    """
    if log is None and not quiet:
        yield
        return
    logger = logging.getLogger(name)

    def keep(record: logging.LogRecord) -> bool:
        """
        Log a record to the run log, then decide whether the console sees it.

        Example:
            >>> keep(logging.makeLogRecord({"levelno": logging.ERROR}))  # doctest: +SKIP
            False


        :param record: Log record.
        :return: True for CRITICAL, or for any record when not quiet.
        """
        if record.levelno >= logging.CRITICAL:
            return True
        if log is not None:
            log.write("reader_log", **context(), **_record_fields(record))
        return not quiet

    logger.addFilter(keep)
    try:
        yield
    finally:
        logger.removeFilter(keep)


@contextmanager
def noting_stop(
    log: RunLog | None,
    event: str,
    progress: Callable[[], Mapping[str, Any]] = dict,
) -> Iterator[None]:
    """
    Log how far a run got if the block stops with an exception, then let it propagate.

    Covers Ctrl-C and other interruptions as well as errors.

    Example:
        >>> with noting_stop(None, "plan_stopped"):
        ...     pass


    :param log: Run log, or None to do nothing.
    :param event: Event name, such as ``plan_stopped``.
    :param progress: Callable returning how far the run got.
    :return: Context manager.
    """
    try:
        yield
    except BaseException as exc:
        if log is not None:
            log.write(event, **progress(), error=f"{type(exc).__name__}: {exc}"[:300])
        raise


def _record_fields(record: logging.LogRecord) -> dict[str, Any]:
    """
    Describe a log record for the run log.

    Example:
        >>> _record_fields(logging.makeLogRecord({"levelname": "ERROR", "msg": "bad NCX"}))["message"]
        'bad NCX'


    :param record: Log record.
    :return: Level, message and, when the record carries one, a trimmed traceback.
    """
    try:
        message = record.getMessage()
    except Exception:  # A bad format string must not stop the read.
        message = str(record.msg)
    fields: dict[str, Any] = {"level": record.levelname, "message": message}
    if record.exc_info and record.exc_info[1] is not None:
        text = "".join(traceback.format_exception(*record.exc_info))
        fields["traceback"] = text[-TRACEBACK_LIMIT:]
    return fields


def _now() -> str:
    """
    Return the current UTC time to the millisecond.

    Example:
        >>> _now().endswith("Z")
        True


    :return: ISO 8601 text ending in ``Z``.
    """
    return datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


__all__ = ["LOG_SUFFIX", "RunLog", "captured_logger", "log_path_for", "noting_stop"]
