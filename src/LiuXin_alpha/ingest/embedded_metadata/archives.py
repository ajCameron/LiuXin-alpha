"""
Decide whether a ``.zip`` is a book format or a container of other files.

Mixed ingest expands a container ``.zip`` into a Store of its own, whose members
are planned there; planning the archive as a format too would catalogue the same
books twice. A ``.zip`` whose members make up one book (HTML pages with their
resources, or only images) is a format of its own and is not expanded. The rules are :func:`classify_archive_members`'s, shared with mixed
ingest.

The ZIP metadata reader only looks inside for packaged ebook members (EPUB,
MOBI, PDF, OPF, PML and so on), so a zipped HTML book has nothing it can read.
For such a book the main member is read directly instead: an OPF first, then
the largest HTML page.
"""

from __future__ import annotations

import io
import zipfile
from collections.abc import Callable
from typing import Any, BinaryIO

from LiuXin_alpha.file_formats.compression.compressed_ebooks import (
    ARCHIVE_BOOK,
    ARCHIVE_CONTAINER,
    classify_archive_members,
    main_book_member,
)

REASON_ARCHIVE_CONTAINER = "archive_container"

MetadataReader = Callable[..., Any]


def archive_kind(stream: BinaryIO) -> str | None:
    """
    Classify a ``.zip`` as ``book`` or ``container`` from its member list.

    The stream is left at its start. An archive that can't be opened returns
    None: the reader then decides, and the integrity check reports the damage.

    Example:
        >>> buffer = io.BytesIO()
        >>> with zipfile.ZipFile(buffer, "w") as archive:
        ...     archive.writestr("a.epub", b"x")
        >>> archive_kind(buffer)
        'container'


    :param stream: Seekable binary stream of the archive.
    :return: ``book``, ``container``, or None when unreadable.
    """
    try:
        stream.seek(0)
        with zipfile.ZipFile(stream) as archive:
            return classify_archive_members(archive.namelist())
    except Exception:  # Damaged or not a ZIP: let the reader judge it.
        return None
    finally:
        try:
            stream.seek(0)
        except Exception:  # noqa: S110 - the stream may already be closed.
            pass


def zipped_book_metadata(
    stream: BinaryIO, reader: MetadataReader, *, max_bytes: int
) -> Any:
    """
    Read a zipped book's metadata from its main member.

    Example:
        >>> buffer = io.BytesIO()
        >>> with zipfile.ZipFile(buffer, "w") as archive:
        ...     archive.writestr("b/ch1.html", "<html><head><title>T</title></head></html>")
        >>> zipped_book_metadata(buffer, lambda s, force_type: (force_type, s.read()[:6]), max_bytes=1024)
        ('html', b'<html>')


    :param stream: Seekable binary stream of the archive.
    :param reader: Metadata reader called as ``reader(stream, force_type=type)``.
    :param max_bytes: Largest member to read.
    :return: The reader's result, or None when there is no member to read.
    :raises Exception: Whatever the reader raises for the member.
    """
    stream.seek(0)
    with zipfile.ZipFile(stream) as archive:
        chosen = main_book_member(archive.infolist())
        if chosen is None:
            return None
        name, kind = chosen
        if archive.getinfo(name).file_size > max_bytes:
            return None
        member = io.BytesIO(archive.read(name))
    member.name = name.rpartition("/")[2]
    return reader(member, force_type=kind)


__all__ = [
    "ARCHIVE_BOOK",
    "ARCHIVE_CONTAINER",
    "REASON_ARCHIVE_CONTAINER",
    "archive_kind",
    "zipped_book_metadata",
]
