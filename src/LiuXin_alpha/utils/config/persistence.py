"""Small, serialized file publications for application-owned configuration.

Reads need no lock: writers replace complete files. The SQLite sidecar supplies
portable process exclusion; thread-local nesting permits one owner to compose
several operations without reopening its own writer lock. No files open on import.
"""

from __future__ import annotations

import hashlib
import os
import sqlite3
import tempfile
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

_local = threading.local()


class ConfigurationConflict(ValueError):
    """The retained revision no longer names the current settings document."""

    code = "configuration_conflict"


def content_revision(content: bytes | None) -> str | None:
    """Identify exact persisted bytes; a missing file has no revision."""
    return None if content is None else hashlib.sha256(content).hexdigest()


def read_optional(path: Path) -> bytes | None:
    """Read a complete published file, distinguishing absence from other failures."""
    try:
        return path.read_bytes()
    except FileNotFoundError:
        return None


@contextmanager
def serialized_file(path: str | Path) -> Iterator[None]:
    """Exclude other participating writers until all nested operations finish."""
    path = Path(path).resolve()
    active = getattr(_local, "active", None)
    if active is None:
        active = _local.active = set()
    if path in active:
        yield
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = path.with_name("." + path.name + ".lock.sqlite")
    try:
        descriptor = os.open(lock, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(descriptor)
    connection = sqlite3.connect(lock, timeout=30)
    try:
        connection.execute("BEGIN IMMEDIATE")
        active.add(path)
        try:
            yield
        finally:
            active.remove(path)
    finally:
        connection.rollback()
        connection.close()


def publish_bytes(path: str | Path, content: bytes) -> None:
    """Flush and replace a private settings file, retaining the old file on failure.

    Callers own serialization and revision checks. A failure after replacement
    may indicate uncertain durability; its retained bytes are recovery evidence.
    """
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=".settings-", dir=path.parent)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(content)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        if hasattr(os, "O_DIRECTORY"):
            descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    finally:
        Path(temporary).unlink(missing_ok=True)
