"""
Find a cover drawn inside an EPUB's first page, wherever LiuXin has just been installed.

Reading that page unpacks the book into LiuXin's scratch folder. When the folder didn't
exist yet, the cover was silently lost.

Example:
    python -m pytest -q tests/metadata/file_sources/test_epub_cover_pages.py
"""

from __future__ import annotations

import io
import zipfile

import pytest

from LiuXin_alpha.metadata.file_sources import epub
from LiuXin_alpha.utils import ptempfiles
from LiuXin_alpha.utils.image_tools.serialization import image_to_png

CONTAINER = """<?xml version="1.0"?>
<container version="1.0" xmlns="urn:oasis:names:tc:opendocument:xmlns:container">
<rootfiles><rootfile full-path="book.opf" media-type="application/oebps-package+xml"/>
</rootfiles></container>"""
PACKAGE = """<?xml version="1.0"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="id">
<metadata xmlns:dc="http://purl.org/dc/elements/1.1/"><dc:title>Emma</dc:title>
<dc:identifier id="id">1</dc:identifier></metadata>
<manifest><item id="page" href="page.xhtml" media-type="application/xhtml+xml"/>
<item id="picture" href="picture.png" media-type="image/png"/></manifest>
<spine><itemref idref="page"/></spine></package>"""
PAGE = """<html xmlns="http://www.w3.org/1999/xhtml"><head><title>Cover</title></head><body>
<svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink"
 width="100%" height="100%" viewBox="0 0 60 90">
<image width="60" height="90" xlink:href="picture.png"/></svg></body></html>"""


@pytest.fixture
def book():
    """Make an EPUB whose only sign of a cover is the picture on its first page."""
    from PIL import Image

    picture = image_to_png(Image.new("RGB", (60, 90), "red"))
    data = io.BytesIO()
    with zipfile.ZipFile(data, "w") as archive:
        archive.writestr("mimetype", "application/epub+zip")
        archive.writestr("META-INF/container.xml", CONTAINER)
        archive.writestr("book.opf", PACKAGE)
        archive.writestr("page.xhtml", PAGE)
        archive.writestr("picture.png", picture)
    data.seek(0)
    return data, picture


@pytest.mark.parametrize("there", [True, False], ids=["folder there", "folder missing"])
def test_a_cover_on_the_first_page_is_found(book, tmp_path, monkeypatch, there):
    scratch = tmp_path / "new" / "scratch"
    if there:
        scratch.mkdir(parents=True)
    monkeypatch.setattr(ptempfiles, "LiuXin_scratch_folder", str(scratch))
    data, picture = book
    assert epub.get_metadata(data, calibre_metadata=True).cover_data == ("png", picture)
    assert list(scratch.iterdir()) == []


def test_a_folder_named_by_the_caller_must_exist(tmp_path):
    missing = tmp_path / "missing"
    with pytest.raises(FileNotFoundError):
        with ptempfiles.TemporaryDirectory(dir=str(missing)):
            pass
    assert not missing.exists()
