"""
Tell a metadata sidecar OPF from an OPF that is a book.

An OPF is a package document. In an unpacked OEB or EPUB tree it is the book
itself: its spine lists the content documents to read, in order. Calibre also
writes a ``metadata.opf`` beside each book in a library folder, holding only the
book's metadata. That file has no spine entries (at most a cover reference), so
it is a description of the book next to it, not a format of it.

The test is structural: an OPF is a book when its spine has at least one
``itemref`` naming an item in its manifest. File names are not trusted.
"""

from __future__ import annotations

from typing import BinaryIO

from lxml import etree  # type: ignore[import-untyped]

# Package documents are small; a larger file is left to the reader to judge.
MAX_SIDECAR_BYTES = 2 * 1024 * 1024
REASON_METADATA_SIDECAR = "metadata_sidecar"


def is_metadata_sidecar(stream: BinaryIO) -> bool:
    """
    Return True when an OPF holds metadata only, with no readable content.

    The stream is left at its start. Anything that can't be parsed as a
    package document, or is too large to be a sidecar, is not called one:
    the metadata reader then decides, as before.

    Example:
        >>> import io
        >>> sidecar = b'<package xmlns="http://www.idpf.org/2007/opf"><metadata/></package>'
        >>> is_metadata_sidecar(io.BytesIO(sidecar))
        True
        >>> book = (
        ...     b'<package xmlns="http://www.idpf.org/2007/opf"><metadata/>'
        ...     b'<manifest><item id="c1" href="c1.xhtml" media-type="application/xhtml+xml"/></manifest>'
        ...     b'<spine><itemref idref="c1"/></spine></package>'
        ... )
        >>> is_metadata_sidecar(io.BytesIO(book))
        False


    :param stream: Seekable binary stream of the OPF.
    :return: Whether the OPF is a metadata sidecar.
    """
    try:
        stream.seek(0)
        data = stream.read(MAX_SIDECAR_BYTES + 1)
        if len(data) > MAX_SIDECAR_BYTES:
            return False
        parser = etree.XMLParser(
            resolve_entities=False, no_network=True, huge_tree=False, recover=False
        )
        root = etree.fromstring(data, parser=parser)
    except Exception:  # Not a parseable package: let the reader judge it.
        return False
    finally:
        try:
            stream.seek(0)
        except Exception:  # noqa: S110 - the stream may already be closed.
            pass
    if _local(root.tag) != "package":
        return False
    manifest_ids = {
        item.get("id")
        for item in root.iter()
        if _local(item.tag) == "item" and _parent_is(item, "manifest")
    }
    return not any(
        _local(ref.tag) == "itemref" and ref.get("idref") in manifest_ids
        for ref in root.iter()
    )


def _local(tag: object) -> str:
    """
    Return an element tag without its namespace.

    Example:
        >>> _local("{http://www.idpf.org/2007/opf}spine")
        'spine'


    :param tag: Element tag; comments and processing instructions have non-string tags.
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
