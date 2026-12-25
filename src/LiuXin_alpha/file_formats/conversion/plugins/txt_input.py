# -*- coding: utf-8 -*-

"""
Convert TXT content into the normalized ebook conversion pipeline.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise txt input through a consuming regression::

        python -m pytest -q tests/file_formats/conversion/plugins/test_plugins_runtime_smoke.py
"""
from __future__ import annotations

import os
import typing as _typing

from LiuXin_alpha.file_formats.conversion.plugin import InputFormatPlugin, OptionRecommendation
from LiuXin_alpha.file_formats.conversion.plugins._workdir import (
    choose_conversion_workdir,
)
from LiuXin_alpha_plugins.api.formats.report import ConversionLossSample
from LiuXin_alpha_plugins.formats.report import ensure_conversion_report
from LiuXin_alpha.utils.calibre import CurrentDir, _ent_pat, walk, xml_entity_to_unicode
from LiuXin_alpha.utils.localization import trans as _
from LiuXin_alpha.utils.ptempfiles import TemporaryDirectory

__license__ = "GPL 3"
__copyright__ = "2009, John Schember <john@nachtimwald.com>"
__docformat__ = "restructuredtext en"

MD_EXTENSIONS = {
    "abbr": _("Abbreviations"),
    "def_list": _("Definition lists"),
    "fenced_code": _("Alternative code block syntax"),
    "footnotes": _("Footnotes"),
    "headerid": _("Allow ids as part of a header"),
    "meta": _("Metadata in the document"),
    "tables": _("Support tables"),
    "toc": _("Generate a table of contents"),
    "wikilinks": _("Wiki style links"),
}


def _decode_text_payload(raw: _typing.Any, encoding: _typing.Any, options: _typing.Any, source_format: _typing.Any) -> _typing.Any:
    """
    Perform the decode text payload operation under explicit file-format and conversion rules.

    Example:
        Exercise  decode text payload through a consuming regression::

            python -m pytest -q tests/file_formats/conversion/plugins/test_plugins_runtime_smoke.py


    :param raw: Value supplied for raw under the utility contract.
    :param encoding: Value supplied for encoding under the utility contract.
    :param options: Value supplied for options under the utility contract.
    :param source_format: Value supplied for source format under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    decoded = raw.decode(encoding, "replace")
    try:
        raw.decode(encoding, "strict")
    except UnicodeDecodeError:
        replacement_count = decoded.count("\ufffd")
        if replacement_count:
            report = ensure_conversion_report(options)
            report.add_loss_event(
                phase="txt-input",
                code="input-decoding-byte-replacement",
                message=(
                    "TXT input decoded with %s replaced %d malformed byte sequence%s with U+FFFD."
                    % (encoding, replacement_count, "" if replacement_count == 1 else "s")
                ),
                count=replacement_count,
                source_format=source_format,
                target_format="oeb",
                edge_name="%s-to-oeb" % source_format,
                samples=[ConversionLossSample.from_text("\ufffd")],
                details={
                    "encoding": encoding,
                    "replacement": "\ufffd",
                },
            )
    return decoded


class TXTInput(InputFormatPlugin):

    """
    Convert txtinput sources into the normalized OEB pipeline model.

    Example:
        Exercise TXTInput through a consuming regression::

            python -m pytest -q tests/file_formats/conversion/plugins/test_plugins_runtime_smoke.py
    """
    name = "TXT Input"
    author = "John Schember"
    description = "Convert TXT files to HTML"
    file_types = {"txt", "txtz", "text", "md", "textile", "markdown"}

    options = {
        OptionRecommendation(
            name="paragraph_type",
            recommended_value="auto",
            choices=["auto", "block", "single", "print", "unformatted", "off"],
            option_help=_(
                "Paragraph structure.\n"
                "choices are ['auto', 'block', 'single', 'print', 'unformatted', "
                "'off']\n"
                "* auto: Try to auto detect paragraph type.\n"
                "* block: Treat a blank line as a paragraph break.\n"
                "* single: Assume every line is a paragraph.\n"
                "* print:  Assume every line starting with 2+ spaces or a tab "
                "starts a paragraph.\n"
                "* unformatted: Most lines have hard line breaks, few/no blank lines or indents. "
                "Tries to determine structure and reformat the differentiate elements.\n"
                "* off: Don't modify the paragraph structure. This is useful when combined with "
                "Markdown or Textile formatting to ensure no formatting is lost."
            ),
        ),
        OptionRecommendation(
            name="formatting_type",
            recommended_value="auto",
            choices=["auto", "plain", "heuristic", "textile", "markdown"],
            option_help=_(
                "Formatting used within the document."
                "* auto: Automatically decide which formatting processor to use.\n"
                "* plain: Do not process the document formatting. Everything is a "
                "paragraph and no styling is applied.\n"
                "* heuristic: Process using heuristics to determine formatting such "
                "as chapter headings and italic text.\n"
                "* textile: Processing using textile formatting.\n"
                "* markdown: Processing using markdown formatting. "
                "To learn more about markdown see"
            )
            + " http://daringfireball.net/projects/markdown/",
        ),
        OptionRecommendation(
            name="preserve_spaces",
            recommended_value=False,
            option_help=_(
                "Normally extra spaces are condensed into a single space. "
                "With this option all spaces will be displayed."
            ),
        ),
        OptionRecommendation(
            name="txt_in_remove_indents",
            recommended_value=False,
            option_help=_(
                "Normally extra space at the beginning of lines is retained. " "With this option they will be removed."
            ),
        ),
        OptionRecommendation(
            name="markdown_extensions",
            recommended_value="footnotes, tables, toc",
            option_help=_(
                "Enable extensions to markdown syntax. Extensions are formatting that is not part "
                "of the standard markdown format. The extensions enabled by default: %default.\n"
                "To learn more about markdown extensions, see "
                "http://pythonhosted.org/Markdown/extensions/index.html\n"
                "This should be a comma separated list of extensions to enable:\n"
            )
            + "\n".join("* %s: %s" % (k, MD_EXTENSIONS[k]) for k in sorted(MD_EXTENSIONS)),
        ),
    }

    def convert(self: _typing.Self, stream: _typing.Any, options: _typing.Any, file_ext: _typing.Any, log: _typing.Any, accelerators: _typing.Any) -> _typing.Any:

        """
        Convert the supplied source into the stage's normalized output representation.

        Example:
            Exercise TXTInput.convert through a consuming regression::

                python -m pytest -q tests/file_formats/conversion/plugins/test_plugins_runtime_smoke.py


        :param stream: Input or output stream wrapped by the terminal or compatibility
            layer.
        :param options: Value supplied for options under the utility contract.
        :param file_ext: Value supplied for file ext under the utility contract.
        :param log: Value supplied for log under the utility contract.
        :param accelerators: Value supplied for accelerators under the utility contract.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        import codecs

        from LiuXin_alpha.file_formats.conversion.preprocess import (
            Dehyphenator,
            DocAnalysis,
        )
        from LiuXin_alpha.file_formats.txt.processor import (
            block_to_single_line,
            convert_basic,
            convert_markdown,
            convert_textile,
            detect_formatting_type,
            detect_paragraph_type,
            normalize_line_endings,
            preserve_spaces,
            remove_indents,
            separate_hard_scene_breaks,
            separate_paragraphs_print_formatted,
            separate_paragraphs_single_line,
        )
        from LiuXin_alpha.utils.libraries.calibre_chardet import detect
        from LiuXin_alpha.utils.libraries.calibre_zipfile import ZipFile

        self.log = log
        work_root = choose_conversion_workdir("_txt_input")
        with CurrentDir(work_root):
            txt = b""
            log.debug("Reading text from file...")
            length = 0

            # Extract content from zip archive.
            if file_ext == "txtz":
                zf = ZipFile(stream)
                with TemporaryDirectory("_txtz_input") as extract_root:
                    zf.extractall(extract_root)
                    for x in walk(extract_root):
                        if os.path.splitext(x)[1].lower() in (".txt", ".text"):
                            with open(x, "rb") as tf:
                                txt += tf.read() + b"\n\n"
            else:
                txt = stream.read()
                if file_ext in {"md", "textile", "markdown"}:
                    options.formatting_type = {"md": "markdown"}.get(file_ext, file_ext)
                    log.info(
                        "File extension indicates particular formatting. "
                        "Forcing formatting type to: %s" % options.formatting_type
                    )
                    options.paragraph_type = "off"

            # Get the encoding of the document - try and standardize it if it's automatically detected
            if options.input_encoding:
                ienc = options.input_encoding
                log.debug("Using user specified input encoding of %s" % ienc)
            else:
                det_encoding = detect(txt)
                det_encoding, confidence = (
                    det_encoding["encoding"],
                    det_encoding["confidence"],
                )
                if det_encoding and det_encoding.lower().replace("_", "-").strip() in (
                    "gb2312",
                    "chinese",
                    "csiso58gb231280",
                    "euc-cn",
                    "euccn",
                    "eucgb2312-cn",
                    "gb2312-1980",
                    "gb2312-80",
                    "iso-ir-58",
                ):
                    # Microsoft Word exports to HTML with encoding incorrectly set to
                    # gb2312 instead of gbk. gbk is a superset of gb2312, anyway.
                    det_encoding = "gbk"
                ienc = det_encoding
                log.debug("Detected input encoding as %s with a confidence of %s%%" % (ienc, confidence * 100))
            # Fallback to using utf-8
            if not ienc:
                ienc = "utf-8"
                log.debug("No input encoding specified and could not auto detect using %s" % ienc)

            # Remove BOM (Byte Order Mark) from start of txt as its presence can confuse markdown
            for bom in (
                codecs.BOM_UTF16_LE,
                codecs.BOM_UTF16_BE,
                codecs.BOM_UTF8,
                codecs.BOM_UTF32_LE,
                codecs.BOM_UTF32_BE,
            ):
                if txt.startswith(bom):
                    txt = txt[len(bom) :]
                    break
            txt = _decode_text_payload(txt, ienc, options, file_ext or "txt")

            # Replace entities
            txt = _ent_pat.sub(xml_entity_to_unicode, txt)

            txt = normalize_line_endings(txt)

            # Determine the paragraph type of the document.
            if options.paragraph_type == "auto":
                options.paragraph_type = detect_paragraph_type(txt)
                if options.paragraph_type == "unknown":
                    log.debug("Could not reliably determine paragraph type using block")
                    options.paragraph_type = "block"
                else:
                    log.debug("Auto detected paragraph type as %s" % options.paragraph_type)

            # Detect formatting
            if options.formatting_type == "auto":
                options.formatting_type = detect_formatting_type(txt)
                log.debug("Auto detected formatting as %s" % options.formatting_type)

            if options.formatting_type == "heuristic":
                setattr(options, "enable_heuristics", True)
                setattr(options, "unwrap_lines", False)
                setattr(options, "smarten_punctuation", True)

            # Reformat paragraphs to block formatting based on the detected type.
            # We don't check for block because the processor assumes block.
            # single and print at transformed to block for processing.
            if options.paragraph_type == "single":
                txt = separate_paragraphs_single_line(txt)
            elif options.paragraph_type == "print":
                txt = separate_hard_scene_breaks(txt)
                txt = separate_paragraphs_print_formatted(txt)
                txt = block_to_single_line(txt)
            elif options.paragraph_type == "unformatted":
                from LiuXin_alpha.file_formats.conversion.utils import (
                    HeuristicProcessor,
                )

                # unwrap lines based on punctuation
                docanalysis = DocAnalysis("txt", txt)
                length = docanalysis.line_length(0.5)
                preprocessor = HeuristicProcessor(options, log=getattr(self, "log", None))
                txt = preprocessor.punctuation_unwrap(length, txt, "txt")
                txt = separate_paragraphs_single_line(txt)
            elif options.paragraph_type == "block":
                txt = separate_hard_scene_breaks(txt)
                txt = block_to_single_line(txt)

            if getattr(options, "enable_heuristics", False) and getattr(options, "dehyphenate", False):
                docanalysis = DocAnalysis("txt", txt)
                if not length:
                    length = docanalysis.line_length(0.5)
                dehyphenator = Dehyphenator(options.verbose, log=self.log)
                txt = dehyphenator(txt, "txt", length)

            # User requested transformation on the text.
            if options.txt_in_remove_indents:
                txt = remove_indents(txt)

            # Preserve spaces will replace multiple spaces to a space
            # followed by the &nbsp; entity.
            if options.preserve_spaces:
                txt = preserve_spaces(txt)

            # Process the text using the appropriate text processor.
            if options.formatting_type == "markdown":
                log.debug("Running text through markdown conversion...")
                try:
                    html = convert_markdown(
                        txt,
                        extensions=[x.strip() for x in options.markdown_extensions.split(",") if x.strip()],
                    )
                except RuntimeError:
                    raise ValueError(
                        "This txt file has malformed markup, it cannot be"
                        " converted by calibre. See http://daringfireball.net/projects/markdown/syntax"
                    )
            elif options.formatting_type == "textile":
                log.debug("Running text through textile conversion...")
                html = convert_textile(txt)
            else:
                log.debug("Running text through basic conversion...")
                flow_size = getattr(options, "flow_size", 0)
                html = convert_basic(txt, epub_split_size_kb=flow_size)

            # Run the HTMLized text through the html processing plugin.
            from LiuXin_alpha.file_formats.plugin_runtime import plugin_for_input_format

            html_input = plugin_for_input_format("html")
            # Use the default encoding from the html input package
            for opt in html_input.options:
                setattr(options, opt.option.name, opt.recommended_value)
            options.input_encoding = "utf-8"
            base = os.getcwd()
            fname = os.path.join(base, "index.html")
            c = 0
            # If the index file already
            while os.path.exists(fname):
                c += 1
                fname = os.path.join(base, "index%d.html" % c)
            htmlfile = open(fname, "wb")
            with htmlfile:
                htmlfile.write(html.encode("utf-8"))
            odi = options.debug_pipeline
            options.debug_pipeline = None
            # Generate oeb from html conversion.
            with open(htmlfile.name, "rb") as bin_htmlfile:
                oeb = html_input.convert(bin_htmlfile, options, "html", log, {})
            options.debug_pipeline = odi
            os.remove(htmlfile.name)

            # Set metadata from file.
            from LiuXin_alpha.file_formats.plugin_runtime import get_file_type_metadata
            from LiuXin_alpha.file_formats.oeb.transforms.metadata import (
                meta_info_to_oeb_metadata,
            )

            if hasattr(stream, "seek"):
                stream.seek(0)
            mi = get_file_type_metadata(stream, file_ext, calibre=True)
            meta_info_to_oeb_metadata(mi, oeb.metadata, log)
            self.html_postprocess_title = mi.title

            return oeb

    def postprocess_book(self: _typing.Self, oeb: _typing.Any, opts: _typing.Any, log: _typing.Any) -> None:
        """
        Perform the postprocess book operation under explicit file-format and conversion rules.

        Example:
            Exercise TXTInput.postprocess book through a consuming regression::

                python -m pytest -q tests/file_formats/conversion/plugins/test_plugins_runtime_smoke.py


        :param oeb: Value supplied for oeb under the utility contract.
        :param opts: Value supplied for opts under the utility contract.
        :param log: Value supplied for log under the utility contract.
        :return: None; the operation mutates state, writes output or performs cleanup in
            place.
        """
        for item in oeb.spine:
            if hasattr(item.data, "xpath"):
                for title in item.data.xpath('//*[local-name()="title"]'):
                    if title.text == _("Unknown"):
                        title.text = self.html_postprocess_title
