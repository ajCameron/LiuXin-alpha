"""
Tell a book's OPF from a metadata sidecar, and calibre's sidecars from others.

An OPF is a package document. In an unpacked OEB or EPUB tree it is the book
itself: its spine lists the content documents to read, in order. Calibre also
writes a ``metadata.opf`` beside each book in a library folder, holding only the
book's metadata. That file has no spine entries (at most a cover reference), so
it describes the book next to it rather than being a format of it.

Calibre's sidecar is calibre's record of the book: what its owner curated, and
usually better than the metadata embedded in the files, which calibre doesn't
rewrite on every edit. So a calibre sidecar becomes the folder's metadata
source; any other sidecar is skipped. A sidecar is calibre's when it is named
``metadata.opf`` and either sits inside a calibre library (a folder tree whose
root holds calibre's ``metadata.db``) or carries calibre's own markers (its
namespace, ``calibre:`` meta entries or a ``calibre`` identifier).
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import BinaryIO

from lxml import etree  # type: ignore[import-untyped]

# Package documents are small; a larger file is left to the reader to judge.
MAX_SIDECAR_BYTES = 2 * 1024 * 1024
REASON_METADATA_SIDECAR = "metadata_sidecar"
CALIBRE_SIDECAR_NAME = "metadata.opf"
CALIBRE_DATABASE_NAME = "metadata.db"
CALIBRE_NAMESPACE = "http://calibre.kovidgoyal.net/2009/metadata"

OPF_BOOK = "book"
OPF_SIDECAR = "sidecar"
OPF_CALIBRE_SIDECAR = "calibre_sidecar"


def classify_opf(stream: BinaryIO) -> str:
    """
    Say whether an OPF is a book, a sidecar, or a sidecar with calibre's markers.

    An OPF is a book when its spine has at least one ``itemref`` naming an item
    in its manifest. Anything that can't be parsed as a package document, or is
    too large to be a sidecar, is called a book: the metadata reader then
    decides, as before. The stream is left at its start.

    Example:
        >>> import io
        >>> classify_opf(io.BytesIO(b'<package xmlns="http://www.idpf.org/2007/opf"><metadata/></package>'))
        'sidecar'
        >>> classify_opf(io.BytesIO(
        ...     b'<package xmlns="http://www.idpf.org/2007/opf"><metadata/>'
        ...     b'<manifest><item id="c1" href="c1.xhtml" media-type="application/xhtml+xml"/></manifest>'
        ...     b'<spine><itemref idref="c1"/></spine></package>'
        ... ))
        'book'


    :param stream: Seekable binary stream of the OPF.
    :return: ``book``, ``sidecar`` or ``calibre_sidecar``.
    """
    root = _parse(stream)
    if root is None or _local(root.tag) != "package":
        return OPF_BOOK
    manifest_ids = {
        item.get("id")
        for item in root.iter()
        if _local(item.tag) == "item" and _parent_is(item, "manifest")
    }
    if any(
        _local(ref.tag) == "itemref" and ref.get("idref") in manifest_ids
        for ref in root.iter()
    ):
        return OPF_BOOK
    return OPF_CALIBRE_SIDECAR if _has_calibre_markers(root) else OPF_SIDECAR


def calibre_library_roots(storage_keys: Iterable[str]) -> frozenset[str]:
    """
    Return the folders that hold calibre's ``metadata.db``: the roots of calibre libraries.

    Example:
        >>> sorted(calibre_library_roots(["lib/metadata.db", "lib/A/B (1)/b.epub", "metadata.db"]))
        ['', 'lib']


    :param storage_keys: Every registered storage key in the Store.
    :return: Library root folders; ``""`` is the Store's top folder.
    """
    roots = set()
    for key in storage_keys:
        folder, _, name = str(key).rpartition("/")
        if name == CALIBRE_DATABASE_NAME:
            roots.add(folder)
    return frozenset(roots)


def in_calibre_library(folder: str, roots: Iterable[str]) -> bool:
    """
    Report whether a folder lies below the root of a calibre library.

    Calibre keeps each book in ``Author/Title (id)`` under the root, so a book
    folder is strictly below it.

    Example:
        >>> in_calibre_library("lib/Ann/Book (3)", {"lib"}), in_calibre_library("lib", {"lib"})
        (True, False)
        >>> in_calibre_library("Ann/Book (3)", {""})
        True


    :param folder: Folder of a file, relative to the Store.
    :param roots: Library roots from :func:`calibre_library_roots`.
    :return: Whether the folder is inside one of the libraries.
    """
    return any(
        (root == "" and folder != "") or folder.startswith(root + "/") for root in roots
    )


def _parse(stream: BinaryIO) -> etree._Element | None:
    """
    Parse a small XML document safely, or return None.

    Entities are not resolved and nothing is fetched. The stream is left at its start.

    Example:
        >>> import io
        >>> _parse(io.BytesIO(b"<a/>")).tag
        'a'


    :param stream: Seekable binary stream.
    :return: The root element, or None if the document is too large or not XML.
    """
    try:
        stream.seek(0)
        data = stream.read(MAX_SIDECAR_BYTES + 1)
        if len(data) > MAX_SIDECAR_BYTES:
            return None
        parser = etree.XMLParser(
            resolve_entities=False, no_network=True, huge_tree=False, recover=False
        )
        return etree.fromstring(data, parser=parser)
    except Exception:  # Not a parseable document: let the reader judge it.
        return None
    finally:
        try:
            stream.seek(0)
        except Exception:  # noqa: S110 - the stream may already be closed.
            pass


def _has_calibre_markers(root: etree._Element) -> bool:
    """
    Report whether a package document was written by calibre.

    Calibre declares its namespace, adds ``calibre:`` meta entries such as
    ``calibre:timestamp``, and records its book id as a ``calibre`` identifier.

    Example:
        >>> _has_calibre_markers(etree.fromstring(b'<package><metadata><meta name="calibre:timestamp" content="x"/></metadata></package>'))
        True


    :param root: The package element.
    :return: Whether any calibre marker is present.
    """
    if CALIBRE_NAMESPACE in (root.nsmap or {}).values():
        return True
    for element in root.iter():
        name = _local(element.tag)
        if name == "meta" and str(element.get("name") or "").startswith("calibre:"):
            return True
        if name == "identifier":
            schemes = {
                str(value).casefold()
                for key, value in element.attrib.items()
                if _local(key) == "scheme"
            }
            if "calibre" in schemes or element.get("id") == "calibre_id":
                return True
    return False


def _local(tag: object) -> str:
    """
    Return an element or attribute name without its namespace.

    Example:
        >>> _local("{http://www.idpf.org/2007/opf}spine")
        'spine'


    :param tag: Element tag or attribute name; comments have non-string tags.
    :return: The local name, or an empty string.
    """
    return tag.rsplit("}", 1)[-1] if isinstance(tag, str) else ""


def _parent_is(element: etree._Element, name: str) -> bool:
    """
    Report whether an element's parent has the given local name.

    Example:
        >>> root = etree.fromstring(b"<manifest><item/></manifest>")
        >>> _parent_is(root[0], "manifest")
        True


    :param element: Element to check.
    :param name: Expected local name of the parent.
    :return: Whether the parent matches.
    """
    parent = element.getparent()
    return parent is not None and _local(parent.tag) == name
