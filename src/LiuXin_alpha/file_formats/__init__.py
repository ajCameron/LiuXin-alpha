"""
Own ebook parsing, rendering, conversion implementations, and their contracts.

Standalone file-plugin selection and composition belong to this package;
application-wide plugin discovery and registry assembly remain outside it.
Import reusable conversion contracts from ``file_formats.conversion.plugin``.

Separation of concerns: file_formats owns format parsing, rendering, conversion,
and reusable conversion contracts, profiles, and the file-plugin runtime; it does
not assemble application services. See ``dev-docs/04 - Seperation of Concerns.md``.

Example:
    Exercise   init   through a consuming regression::

        python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
"""


from __future__ import with_statement
from __future__ import annotations

import typing as _typing
from importlib.util import find_spec

import traceback
import os
import re

from LiuXin_alpha.utils.storage.local import CurrentDir
from LiuXin_alpha.utils.logging import prints
from LiuXin_alpha.utils.resources import P
from LiuXin_alpha.utils.resources import I

from LiuXin_alpha.utils.libraries.liuxin_six import six_unicode

__license__ = "GPL v3"
__copyright__ = "2008, Kovid Goyal <kovid at kovidgoyal.net>"


class ConversionError(Exception):
    """
    Thrown when something goes wrong in the conversion process.

    Example:
        Exercise ConversionError through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
    """
    def __init__(self: _typing.Self, msg: _typing.Any, only_msg: bool = False) -> None:
        """
        Initialize and validate the conversionerror state.

        Example:
            Exercise ConversionError.  init   through a consuming regression::

                python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


        :param msg: Value supplied for msg under the utility contract.
        :param only_msg: Value supplied for only msg under the utility contract.
        :return: None; validated state is stored on the receiving object.
        """
        Exception.__init__(self, msg)
        self.only_msg = only_msg


class UnknownFormatError(Exception):
    """
    Report a unknownformaterror encountered while processing an ebook format.

    Example:
        Exercise UnknownFormatError through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
    """
    pass


class DRMError(ValueError):
    """
    Report a drmerror encountered while processing an ebook format.

    Example:
        Exercise DRMError through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
    """
    pass


class ParserError(ValueError):
    """
    Report a parsererror encountered while processing an ebook format.

    Example:
        Exercise ParserError through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
    """
    pass


# Todo: Merge into LX constants
BOOK_EXTENSIONS = [
    "lrf",
    "rar",
    "zip",
    "rtf",
    "lit",
    "txt",
    "txtz",
    "text",
    "htm",
    "xhtm",
    "html",
    "htmlz",
    "xhtml",
    "pdf",
    "pdb",
    "updb",
    "pdr",
    "prc",
    "mobi",
    "azw",
    "doc",
    "epub",
    "fb2",
    "fbz",
    "djv",
    "djvu",
    "lrx",
    "cbr",
    "cbz",
    "cbc",
    "oebzip",
    "rb",
    "imp",
    "odt",
    "chm",
    "tpz",
    "azw1",
    "pml",
    "pmlz",
    "mbp",
    "tan",
    "snb",
    "xps",
    "oxps",
    "azw4",
    "book",
    "zbf",
    "pobi",
    "docx",
    "docm",
    "md",
    "textile",
    "markdown",
    "ibook",
    "ibooks",
    "iba",
    "azw3",
    "ps",
    "kepub",
]


class HTMLRenderer(object):
    """
    Provide the htmlrenderer contract for validated ebook processing.

    Example:
        Exercise HTMLRenderer through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py
    """
    def __init__(self: _typing.Self, page: _typing.Any, loop: _typing.Any) -> None:
        """
        Initialize and validate the htmlrenderer state.

        Example:
            Exercise HTMLRenderer.  init   through a consuming regression::

                python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


        :param page: Value supplied for page under the utility contract.
        :param loop: Value supplied for loop under the utility contract.
        :return: None; validated state is stored on the receiving object.
        """
        self.page, self.loop = page, loop
        self.data = ""
        self.exception = self.tb = None

    def __call__(self: _typing.Self, ok: _typing.Any) -> None:
        """
        Perform the call operation under explicit file-format and conversion rules.

        Example:
            Exercise HTMLRenderer.  call   through a consuming regression::

                python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


        :param ok: Value supplied for ok under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        from PyQt5.Qt import QImage, QPainter, QByteArray, QBuffer

        try:
            if not ok:
                raise RuntimeError("Rendering of HTML failed.")
            de = self.page.mainFrame().documentElement()
            pe = de.findFirst("parsererror")
            if not pe.isNull():
                raise ParserError(pe.toPlainText())
            image = QImage(self.page.viewportSize(), QImage.Format_ARGB32)
            image.setDotsPerMeterX(96 * (100 / 2.54))
            image.setDotsPerMeterY(96 * (100 / 2.54))
            painter = QPainter(image)
            self.page.mainFrame().render(painter)
            painter.end()
            ba = QByteArray()
            buf = QBuffer(ba)
            buf.open(QBuffer.WriteOnly)
            image.save(buf, "JPEG")
            self.data = str(ba.data())
        except Exception as e:
            self.exception = e
            self.traceback = traceback.format_exc()
        finally:
            self.loop.exit(0)


def return_raster_image(path: _typing.Any, root: str = "") -> _typing.Any:
    """
    Perform the return raster image operation under explicit file-format and conversion rules.

    Example:
        Exercise return raster image through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param path: Filesystem path read, written, normalized or validated by the
        operation.
    :param root: When given, only an image inside this folder is read.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from LiuXin_alpha.file_formats.utils import is_existing_subpath
    from LiuXin_alpha.utils.image_tools.imghdr import what

    # Only read images inside root, so a book's pages cannot name files
    # elsewhere on the disk
    if root and not is_existing_subpath(path, root):
        return None
    if os.access(path, os.R_OK):
        with open(path, "rb") as f:
            raw = f.read()
        if what(None, raw) not in (None, "svg"):
            return raw


def extract_cover_from_embedded_svg(html: _typing.Any, base: _typing.Any, log: _typing.Any, root: str = "") -> _typing.Any:
    """
    Extract cover from embedded svg under the format's safety and compatibility rules.

    Example:
        Exercise extract cover from embedded svg through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param html: Value supplied for html under the utility contract.
    :param base: Value supplied for base under the utility contract.
    :param log: Value supplied for log under the utility contract.
    :param root: The book's folder: images outside it are not read. When not
        given, the page's own folder.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from lxml import etree
    from LiuXin_alpha.file_formats.oeb.base import XPath, SVG, XLINK

    doc = etree.fromstring(html)

    svg = XPath("//svg:svg")(doc)
    if len(svg) == 1 and len(svg[0]) == 1 and svg[0][0].tag == SVG("image"):
        image = svg[0][0]
        href = image.get(XLINK("href"), None)
        if href:
            path = os.path.join(base, *href.split("/"))
            return return_raster_image(path, root or base)


def extract_calibre_cover(raw: _typing.Any, base: _typing.Any, log: _typing.Any, root: str = "") -> _typing.Any:
    """
    Extract a cover from a html tree.

    Example:
        Exercise extract calibre cover through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param raw: Value supplied for raw under the utility contract.
    :param base: Value supplied for base under the utility contract.
    :param log: Value supplied for log under the utility contract.
    :param root: The book's folder: images outside it are not read. When not
        given, the page's own folder.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from LiuXin_alpha.file_formats.utils import extract_calibre_cover as _extract_calibre_cover

    return _extract_calibre_cover(raw, base, log, root=root)


def render_html_svg_workaround(
    path_to_html: _typing.Any, log: _typing.Any, width: int = 590, height: int = 750, root: str = ""
) -> _typing.Any:
    """
    Render html data (which might or might not include an svg file) as a image. This is what's used to generate a cover for a book when an actual image can't be extracted - the first page of the book is rendered and that#s returned.

    Example:
        Exercise render html svg workaround through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param path_to_html: Value supplied for path to html under the utility contract.
    :param log: Value supplied for log under the utility contract.
    :param width: Value supplied for width under the utility contract.
    :param height: Value supplied for height under the utility contract.
    :param root: The book's folder: images outside it are not read. When not
        given, the page's own folder.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from LiuXin_alpha.file_formats.oeb.base import SVG_NS

    with open(path_to_html, "rb") as f:
        raw = f.read()
    data = None

    # Look for a svg image in the raw data
    if SVG_NS.encode("utf-8") in raw:
        try:
            data = extract_cover_from_embedded_svg(raw, os.path.dirname(path_to_html), log, root=root)
        except:
            pass

    if data is None:
        try:
            data = extract_calibre_cover(raw, os.path.dirname(path_to_html), log, root=root)
        except:
            pass

    # Todo: Install https://github.com/AdamN/python-webkit2png as a fallback for when PyQt isn't installed at all
    if data is None:
        try:
            from LiuXin_alpha.file_formats.rendering import is_ok_to_use_qt
        except Exception:
            is_ok_to_use_qt = lambda: False

        if is_ok_to_use_qt():
            data = render_html_data(path_to_html, width, height)
        elif find_spec("PyQt5") is not None:
            # Without it the new process could only report that it has no renderer, and
            # starting one takes about 0.1 s for every book which has no cover.
            try:
                from LiuXin_alpha.utils.ipc.simple_worker import fork_job, WorkerError
            except ModuleNotFoundError:
                fork_job = WorkerError = None

            if fork_job is not None:
                try:
                    result = fork_job(
                        "LiuXin_alpha.file_formats",
                        "render_html_data",
                        (path_to_html, width, height),
                        no_output=True,
                    )
                    data = result["result"]
                except WorkerError as err:
                    prints(err.orig_tb)
                except Exception:
                    traceback.print_exc()

    return data


def render_html_data(path_to_html: _typing.Any, width: _typing.Any, height: _typing.Any) -> _typing.Any:
    """
    Perform the render html data operation under explicit file-format and conversion rules.

    Example:
        Exercise render html data through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param path_to_html: Value supplied for path to html under the utility contract.
    :param width: Value supplied for width under the utility contract.
    :param height: Value supplied for height under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    renderer = render_html(path_to_html, width, height)
    return getattr(renderer, "data", None)


def render_html(path_to_html: _typing.Any, width: int = 590, height: int = 750, as_xhtml: bool = True) -> _typing.Any:
    """
    Perform the render html operation under explicit file-format and conversion rules.

    Example:
        Exercise render html through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param path_to_html: Value supplied for path to html under the utility contract.
    :param width: Value supplied for width under the utility contract.
    :param height: Value supplied for height under the utility contract.
    :param as_xhtml: Value supplied for as xhtml under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    try:
        from PyQt5.QtWebKitWidgets import QWebPage
        from PyQt5.Qt import QEventLoop, QPalette, Qt, QUrl, QSize
    except Exception:
        return None
    try:
        from LiuXin_alpha.file_formats.rendering import is_ok_to_use_qt
    except Exception:
        return None

    if not is_ok_to_use_qt():
        return None
    path_to_html = os.path.abspath(path_to_html)
    with CurrentDir(os.path.dirname(path_to_html)):
        page = QWebPage()
        settings = page.settings()
        settings.setAttribute(settings.PluginsEnabled, False)
        pal = page.palette()
        pal.setBrush(QPalette.Background, Qt.white)
        page.setPalette(pal)
        page.setViewportSize(QSize(width, height))
        page.mainFrame().setScrollBarPolicy(Qt.Vertical, Qt.ScrollBarAlwaysOff)
        page.mainFrame().setScrollBarPolicy(Qt.Horizontal, Qt.ScrollBarAlwaysOff)
        loop = QEventLoop()
        renderer = HTMLRenderer(page, loop)
        page.loadFinished.connect(renderer, type=Qt.QueuedConnection)
        if as_xhtml:
            with open(path_to_html, "rb") as f:
                page.mainFrame().setContent(f.read(), "application/xhtml+xml", QUrl.fromLocalFile(path_to_html))
        else:
            page.mainFrame().load(QUrl.fromLocalFile(path_to_html))
        loop.exec_()
    renderer.loop = renderer.page = None
    page.loadFinished.disconnect()
    del page
    del loop
    if isinstance(renderer.exception, ParserError) and as_xhtml:
        return render_html(path_to_html, width=width, height=height, as_xhtml=False)
    return renderer


def check_ebook_format(stream: _typing.Any, current_guess: _typing.Any) -> _typing.Any:
    """
    Perform the check ebook format operation under explicit file-format and conversion rules.

    Example:
        Exercise check ebook format through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param stream: Input or output stream wrapped by the terminal or compatibility
        layer.
    :param current_guess: Value supplied for current guess under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    ans = current_guess
    if current_guess.lower() in ("prc", "mobi", "azw", "azw1", "azw3"):
        stream.seek(0)
        if stream.read(3) == b"TPZ":
            ans = "tpz"
        stream.seek(0)
    return ans


def normalize(x: _typing.Any) -> _typing.Any:
    """
    Brings a unicode string into normal form. There may be multiple different ways of representing a unicode string which are human readable as the same - however they will differ on a bytes level. Normalization brings a unicode string into a form suitable for comparison.

    Example:
        Exercise normalize through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param x: Value supplied for x under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if isinstance(x, str):
        import unicodedata

        x = unicodedata.normalize("NFC", x)
    return x


def calibre_cover(
    title: _typing.Any, author_string: _typing.Any, series_string: _typing.Any = None, output_format: str = "jpg", title_size: int = 46, author_size: int = 36, logo_path: _typing.Any = None
) -> _typing.Any:
    """
    Generate a custom cover file for your books.

    Example:
        Exercise calibre cover through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param title: Value supplied for title under the utility contract.
    :param author_string: Value supplied for author string under the utility contract.
    :param series_string: Value supplied for series string under the utility contract.
    :param output_format: Value supplied for output format under the utility contract.
    :param title_size: Value supplied for title size under the utility contract.
    :param author_size: Value supplied for author size under the utility contract.
    :param logo_path: Value supplied for logo path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    # Initial normalization
    title = normalize(title)
    author_string = normalize(author_string)
    series_string = normalize(series_string)

    # Import resources
    from LiuXin_alpha.utils.wrappers.magick.draw import create_cover_page, TextLine
    import regex

    # Determine how the text is going to appear
    pat = regex.compile(r"\p{Cf}+", flags=regex.VERSION1)  # remove non-printing chars like the soft hyphen
    text = pat.sub("", title + author_string + (series_string or ""))
    font_path = P("fonts/liberation/LiberationSerif-Bold.ttf")
    from LiuXin_alpha.utils.fonts.utils import get_font_for_text

    font = open(font_path, "rb").read()
    c = get_font_for_text(text, font)
    cleanup = False
    if c is not None and c != font:
        from LiuXin_alpha.utils.ptempfiles import PersistentTemporaryFile

        pt = PersistentTemporaryFile(".ttf")
        pt.write(c)
        pt.close()
        font_path = pt.name
        cleanup = True

    # Build the final encoded lines to go to the cover creator
    lines = [
        TextLine(pat.sub("", title), title_size, font_path=font_path),
        TextLine(pat.sub("", author_string), author_size, font_path=font_path),
    ]
    if series_string:
        lines.append(TextLine(pat.sub("", series_string), author_size, font_path=font_path))

    if logo_path is None:
        logo_path = I("library.png")
    try:
        return create_cover_page(
            lines, logo_path, output_format="jpg", texture_opacity=0.3, texture_data=I("cover_texture.png", data=True)
        )
    finally:
        if cleanup:
            os.remove(font_path)


UNIT_RE = re.compile(r"^(-*[0-9]*[.]?[0-9]*)\s*(%|em|ex|en|px|mm|cm|in|pt|pc|rem)$")


def unit_convert(value: _typing.Any, base: _typing.Any, font: _typing.Any, dpi: _typing.Any, body_font_size: int = 12) -> _typing.Any:
    """
    Return value in pts

    Example:
        Exercise unit convert through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param value: Value normalized, stored, formatted or returned.
    :param base: Value supplied for base under the utility contract.
    :param font: Value supplied for font under the utility contract.
    :param dpi: Value supplied for dpi under the utility contract.
    :param body_font_size: Value supplied for body font size under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if isinstance(value, (int, float)):
        return value
    try:
        return float(value) * 72.0 / dpi
    except:
        pass
    result = value
    m = UNIT_RE.match(value)
    if m is not None and m.group(1):
        value = float(m.group(1))
        unit = m.group(2)
        if unit == "%":
            result = (value / 100.0) * base
        elif unit == "px":
            result = value * 72.0 / dpi
        elif unit == "in":
            result = value * 72.0
        elif unit == "pt":
            result = value
        elif unit == "em":
            result = value * font
        elif unit in ("ex", "en"):
            # This is a hack for ex since we have no way to know
            # the x-height of the font
            font = font
            result = value * font * 0.5
        elif unit == "pc":
            result = value * 12.0
        elif unit == "mm":
            result = value * 2.8346456693
        elif unit == "cm":
            result = value * 28.346456693
        elif unit == "rem":
            result = value * body_font_size
    return result


def generate_masthead(title: _typing.Any, output_path: _typing.Any = None, width: int = 600, height: int = 60) -> _typing.Any:
    """
    Perform the generate masthead operation under explicit file-format and conversion rules.

    Example:
        Exercise generate masthead through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param title: Value supplied for title under the utility contract.
    :param output_path: Value supplied for output path under the utility contract.
    :param width: Value supplied for width under the utility contract.
    :param height: Value supplied for height under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    from LiuXin_alpha.file_formats.conversion.config import load_defaults

    recs = load_defaults("mobi_output")
    masthead_font_family = recs.get("masthead_font", None)
    from LiuXin_alpha.file_formats.covers import generate_masthead

    return generate_masthead(
        title, output_path=output_path, width=width, height=height, font_family=masthead_font_family
    )


def escape_xpath_attr(value: _typing.Any) -> _typing.Any:
    """
    Perform the escape xpath attr operation under explicit file-format and conversion rules.

    Example:
        Exercise escape xpath attr through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param value: Value normalized, stored, formatted or returned.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    if '"' in value:
        if "'" in value:
            parts = re.split('("+)', value)
            ans = []
            for x in parts:
                if x:
                    q = "'" if '"' in x else '"'
                    ans.append(q + x + q)
            return "concat(%s)" % ", ".join(ans)
        else:
            return "'%s'" % value
    return '"%s"' % value


def parse_css_length(value: _typing.Any) -> tuple[_typing.Any, ...]:
    """
    Parse css length under the format's safety and compatibility rules.

    Example:
        Exercise parse css length through a consuming regression::

            python -m pytest -q tests/file_formats/test_top_level_file_formats_helpers.py


    :param value: Value normalized, stored, formatted or returned.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    try:
        m = UNIT_RE.match(value)
    except TypeError:
        return None, None
    if m is not None and m.group(1):
        value = float(m.group(1))
        unit = m.group(2)
        return value, unit.lower()
    return None, None
