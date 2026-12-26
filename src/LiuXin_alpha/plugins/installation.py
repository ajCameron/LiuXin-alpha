"""Stage ZIP archive replacement and retain the old bytes until publication succeeds."""

import logging
import os
import shutil
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from LiuXin_alpha.utils.durable_files import sync_file


def _discard(path: Path) -> None:
    """Do not undo a committed publication because temporary-file cleanup failed."""
    try:
        path.unlink(missing_ok=True)
    except OSError:
        logging.getLogger(__name__).warning(
            "Retained plugin staging file: %s", path, exc_info=True
        )


def _sync_directory(directory: Path) -> None:
    if hasattr(os, "O_DIRECTORY"):
        descriptor = os.open(directory, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)


def _stage(source: Path, directory: Path) -> Path:
    descriptor, name = tempfile.mkstemp(prefix=".plugin-", suffix=".zip", dir=directory)
    staged = Path(name)
    try:
        os.close(descriptor)
        shutil.copyfile(source, staged)
        sync_file(staged)
        return staged
    except BaseException:
        _discard(staged)
        raise


@contextmanager
def replace_archive(source: Path, destination: Path) -> Iterator[None]:
    """Publish complete bytes and restore the old archive if the caller aborts.

    Both staged files live beside the destination for atomic replacement. Copy
    failures leave the installed archive intact. If rollback itself fails, retain
    the backup and report both errors for operator recovery.
    """
    staged = _stage(source, destination.parent)
    backup = None
    published = False
    retain_backup = False
    try:
        if destination.exists():
            backup = _stage(destination, destination.parent)
        os.replace(staged, destination)
        published = True
        _sync_directory(destination.parent)
        yield
    except BaseException as failure:
        if published:
            try:
                if backup is not None:
                    os.replace(backup, destination)
                else:
                    destination.unlink(missing_ok=True)
                _sync_directory(destination.parent)
            except BaseException as recovery:
                retain_backup = True
                raise BaseExceptionGroup(
                    f"Plugin publication and rollback failed; retained backup: {backup}",
                    [failure, recovery],
                ) from None
        raise
    finally:
        _discard(staged)
        if backup is not None and not retain_backup:
            _discard(backup)


@contextmanager
def remove_archive(path: Path) -> Iterator[None]:
    """Withdraw an installed archive and restore it if configuration fails."""
    if not path.exists():
        yield
        return
    descriptor, name = tempfile.mkstemp(
        prefix=".plugin-", suffix=".zip", dir=path.parent
    )
    os.close(descriptor)
    backup = Path(name)
    moved = False
    retain_backup = False
    try:
        os.replace(path, backup)
        moved = True
        _sync_directory(path.parent)
        yield
    except BaseException as failure:
        if moved:
            try:
                os.replace(backup, path)
                _sync_directory(path.parent)
            except BaseException as recovery:
                retain_backup = True
                raise BaseExceptionGroup(
                    f"Plugin removal and rollback failed; retained backup: {backup}",
                    [failure, recovery],
                ) from None
        raise
    finally:
        if not retain_backup:
            _discard(backup)
