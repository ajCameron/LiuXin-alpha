"""
Spot files whose container structure says they are cut short or broken.

Metadata readers are forgiving: calibre's EPUB reader can still find the OPF in
an archive whose end is missing, so a truncated file can be planned and written
as an ordinary book. These checks are cheap and structural, using the stream the
reader already has open:

- ZIP-based formats (EPUB, DOCX, ODT, CBZ, HTMLZ and so on): the central
  directory at the end must parse, and every member must lie inside the file.
- PDF: an ``%%EOF`` marker must be near the end.
- Palm database formats (MOBI, AZW, AZW3, PRC, PDB): the record table must be
  complete, and every record must start inside the file.
- Any format: a file of zero bytes.

They don't decompress anything or check CRCs, so damage in the middle of a
file can pass. A problem is reported, never raised: the book is still planned,
flagged ``file_damaged`` for a reviewer.
"""

from __future__ import annotations

import io
import struct
import zipfile
from typing import BinaryIO

ZIP_FORMATS = frozenset(
    {"epub", "kepub", "docx", "odt", "cbz", "htmlz", "txtz", "pmlz", "fbz", "zip"}
)
PDB_FORMATS = frozenset({"mobi", "azw", "azw3", "azw4", "prc", "pdb"})
_PDF_TAIL_BYTES = 2048
_PDB_HEADER_BYTES = 78


def check_integrity(stream: BinaryIO, extension: str) -> str | None:
    """
    Describe structural damage in a file, or return None when none is found.

    The stream is left at its start. A check that itself fails reports nothing:
    it must never be the reason a file isn't read.

    Example:
        >>> check_integrity(io.BytesIO(b""), "epub")
        'empty file'
        >>> check_integrity(io.BytesIO(b"PK\\x03\\x04 cut off"), "epub")
        'ZIP container is damaged: File is not a zip file'
        >>> check_integrity(io.BytesIO(b"%PDF-1.4 ... %%EOF\\n"), "pdf") is None
        True


    :param stream: Seekable binary stream of the whole file.
    :param extension: The file's lower-case extension, without the dot.
    :return: A short description of the damage, or None.
    """
    try:
        size = stream.seek(0, io.SEEK_END)
        if size == 0:
            return "empty file"
        if extension in ZIP_FORMATS:
            return _zip_damage(stream, size)
        if extension == "pdf":
            return _pdf_damage(stream, size)
        if extension in PDB_FORMATS:
            return _pdb_damage(stream, size)
        return None
    except Exception:  # A check must never stop a file being read.
        return None
    finally:
        try:
            stream.seek(0)
        except Exception:  # noqa: S110 - the stream may already be closed.
            pass


def _zip_damage(stream: BinaryIO, size: int) -> str | None:
    """
    Check a ZIP's central directory and that each member fits in the file.

    Example:
        >>> buffer = io.BytesIO()
        >>> with zipfile.ZipFile(buffer, "w") as archive:
        ...     archive.writestr("mimetype", "application/epub+zip")
        >>> _zip_damage(buffer, len(buffer.getvalue())) is None
        True


    :param stream: Seekable stream of the archive.
    :param size: Its length in bytes.
    :return: The damage, or None.
    """
    stream.seek(0)
    try:
        with zipfile.ZipFile(stream) as archive:
            for info in archive.infolist():
                if info.header_offset + info.compress_size > size:
                    return f"ZIP member {info.filename!r} runs past the end of the file"
    except (zipfile.BadZipFile, zipfile.LargeZipFile, EOFError, OSError) as exc:
        return f"ZIP container is damaged: {str(exc).strip() or type(exc).__name__}"
    return None


def _pdf_damage(stream: BinaryIO, size: int) -> str | None:
    """
    Check that a PDF ends with an ``%%EOF`` marker.

    Example:
        >>> _pdf_damage(io.BytesIO(b"%PDF-1.4 1 0 obj"), 16)
        'PDF has no end-of-file marker; it may be truncated'


    :param stream: Seekable stream of the document.
    :param size: Its length in bytes.
    :return: The damage, or None.
    """
    stream.seek(max(0, size - _PDF_TAIL_BYTES))
    if b"%%EOF" in stream.read(_PDF_TAIL_BYTES):
        return None
    return "PDF has no end-of-file marker; it may be truncated"


def _pdb_damage(stream: BinaryIO, size: int) -> str | None:
    """
    Check a Palm database's record table against the file's length.

    The header is 78 bytes; the record count is at offset 76, followed by one
    8-byte entry per record whose first 4 bytes are the record's offset.

    Example:
        >>> header = bytes(76) + struct.pack(">H", 1) + struct.pack(">II", 200, 0)
        >>> _pdb_damage(io.BytesIO(header), len(header))
        'record 0 starts past the end of the file; it may be truncated'


    :param stream: Seekable stream of the database.
    :param size: Its length in bytes.
    :return: The damage, or None.
    """
    stream.seek(0)
    header = stream.read(_PDB_HEADER_BYTES)
    if len(header) < _PDB_HEADER_BYTES:
        return "too short for a Palm database header"
    (count,) = struct.unpack(">H", header[76:78])
    table = stream.read(8 * count)
    if len(table) < 8 * count:
        return "the record table is cut off"
    for index in range(count):
        (offset,) = struct.unpack(">I", table[8 * index : 8 * index + 4])
        if offset > size:
            return (
                f"record {index} starts past the end of the file; it may be truncated"
            )
    return None
