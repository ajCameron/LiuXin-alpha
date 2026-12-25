"""
Provide test mobi output end to end and unicode torture utility behavior.

The module keeps compatibility policy, normalization and resource ownership explicit
for callers.

Example:
    Exercise test mobi output end to end and unicode torture through a consuming regression::

        python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py
"""
from __future__ import annotations

import sys
import types
import unicodedata
from pathlib import Path
from types import SimpleNamespace
from xml.etree import ElementTree as ET

import pytest

from LiuXin_alpha.file_formats.conversion.plugins.mobi_input import MOBIInput
from LiuXin_alpha.file_formats.conversion.plugins.mobi_output import MOBIOutput
from LiuXin_alpha.file_formats.oeb.base import OEBBook
from LiuXin_alpha.file_formats.oeb.reader import OEBReader
from LiuXin_alpha.utils.logging import default_log
from tests.support.deterministic_conversion import (
    assert_bytes_deterministic,
    freeze_package_version,
    freeze_uuid4,
    sha256_hex,
)

UNICODE_TORTURE_LINES = [
    "Latin accents: naïve coöperate façade déjà vu.",
    "Greek: Καλημέρα κόσμε.",
    "Cyrillic: Здравствуйте, мир.",
    "Arabic RTL: مرحبا بالعالم.",
    "Hebrew RTL: שלום עולם.",
    "Devanagari: नमस्ते दुनिया।",
    "CJK: 你好，世界。こんにちは世界。안녕하세요 세계.",
    "Combining marks: cafe\u0301 co\u0308perate A\u030A.",
    "Emoji and ZWJ: 👩🏽\u200d🔬 👨\u200d👩\u200d👧\u200d👦 🏳️\u200d🌈 🙂.",
    "Directionality: \u202bRTL block\u202c and \u200fmarks\u200f.",
]


class _Log:
    """
    Provide the log contract for validated ebook processing.

    Example:
        Exercise  Log through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py
    """
    def __call__(self, *args, **kwargs):
        """
        Perform the call operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.  call   through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None

    def info(self, *args, **kwargs):
        """
        Perform the info operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.info through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None

    def debug(self, *args, **kwargs):
        """
        Perform the debug operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.debug through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None

    def warning(self, *args, **kwargs):
        """
        Perform the warning operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.warning through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None

    warn = warning

    def error(self, *args, **kwargs):
        """
        Perform the error operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.error through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None

    def exception(self, *args, **kwargs):
        """
        Perform the exception operation under explicit file-format and conversion rules.

        Example:
            Exercise  Log.exception through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param args: Positional values forwarded to the compatibility implementation.
        :param kwargs: Keyword values forwarded to the compatibility implementation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        return None


def _install_customize_ui_stub(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Perform the install customize ui stub operation under explicit file-format and conversion rules.

    Example:
        Exercise  install customize ui stub through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    fake_ui = types.ModuleType("LiuXin_alpha.file_formats.plugin_runtime")
    cbz_plugin = object()
    fake_ui.plugin_for_input_format = lambda fmt: cbz_plugin if fmt == "cbz" else object()
    monkeypatch.setitem(sys.modules, "LiuXin_alpha.file_formats.plugin_runtime", fake_ui)


def _profile() -> SimpleNamespace:
    # Minimal profile fields used by MOBI transforms in tests.
    """
    Perform the profile operation under explicit file-format and conversion rules.

    Example:
        Exercise  profile through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    fnums = {8: 3, 10: 4, 12: 5, 14: 6, 16: 7}
    return SimpleNamespace(width=600, height=800, dpi=96, fbase=16, fnums=fnums, mobi_ems_per_blockquote=2)


def _mobi_output_opts(*, mode: str = "old") -> SimpleNamespace:
    """
    Perform the mobi output opts operation under explicit file-format and conversion rules.

    Example:
        Exercise  mobi output opts through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param mode: Open or adapter mode controlling read/write behavior.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    return SimpleNamespace(
        mobi_file_type=mode,
        prefer_author_sort=False,
        no_inline_toc=False,
        toc_title=None,
        dont_compress=False,
        mobi_ignore_margins=False,
        mobi_toc_at_start=False,
        extract_to=None,
        share_not_sync=False,
        mobi_keep_original_images=False,
        linearize_tables=False,
        pretty_print=False,
        mobi_periodical=False,
        expand_css=False,
        source=_profile(),
        dest=_profile(),
    )


def _mobi_input_opts() -> SimpleNamespace:
    """
    Perform the mobi input opts operation under explicit file-format and conversion rules.

    Example:
        Exercise  mobi input opts through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    return SimpleNamespace(input_encoding="utf-8", debug_pipeline=False)


def _write_unicode_oeb_dir(base: Path) -> Path:
    """
    Write unicode oeb dir under the format's safety and compatibility rules.

    Example:
        Exercise  write unicode oeb dir through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param base: Value supplied for base under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    title = "主題 🙂 — Καλημέρα — مرحبا — 漢字"
    author = "Äuthor Ω — लेखक — 著者"
    body = "\n".join(f"<p>{line}</p>" for line in UNICODE_TORTURE_LINES)
    chapter = f"""<html xmlns="http://www.w3.org/1999/xhtml">
  <head><title>{title}</title></head>
  <body>
    <h1 id="top">{title}</h1>
    {body}
  </body>
</html>
"""
    opf = f"""<?xml version="1.0" encoding="utf-8"?>
<package xmlns="http://www.idpf.org/2007/opf" version="2.0" unique-identifier="BookId">
  <metadata xmlns:dc="http://purl.org/dc/elements/1.1/">
    <dc:title>{title}</dc:title>
    <dc:creator xmlns:opf="http://www.idpf.org/2007/opf" opf:role="aut">{author}</dc:creator>
    <dc:language>en</dc:language>
    <dc:date>2001-02-03</dc:date>
    <dc:identifier id="BookId">urn:uuid:aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee</dc:identifier>
    <dc:description>{" | ".join(UNICODE_TORTURE_LINES[:4])}</dc:description>
  </metadata>
  <manifest>
    <item id="chap" href="chapter.xhtml" media-type="application/xhtml+xml"/>
    <item id="ncx" href="toc.ncx" media-type="application/x-dtbncx+xml"/>
  </manifest>
  <spine toc="ncx">
    <itemref idref="chap"/>
  </spine>
</package>
"""
    ncx = """<?xml version="1.0"?>
<ncx xmlns="http://www.daisy.org/z3986/2005/ncx/" version="2005-1">
  <head/>
  <docTitle><text>Unicode Torture</text></docTitle>
  <navMap>
    <navPoint id="n1" playOrder="1">
      <navLabel><text>Start</text></navLabel>
      <content src="chapter.xhtml#top"/>
    </navPoint>
  </navMap>
</ncx>
"""
    (base / "metadata.opf").write_text(opf, encoding="utf-8")
    (base / "chapter.xhtml").write_text(chapter, encoding="utf-8")
    (base / "toc.ncx").write_text(ncx, encoding="utf-8")
    return base / "metadata.opf"


def _load_oeb(opf_path: Path) -> OEBBook:
    """
    Perform the load oeb operation under explicit file-format and conversion rules.

    Example:
        Exercise  load oeb through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param opf_path: Value supplied for opf path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    oeb = OEBBook(default_log, lambda x: x)
    OEBReader()(oeb, str(opf_path))
    return oeb


def _extract_roundtrip_html(workdir: Path, mobi_path: Path) -> str:
    """
    Extract roundtrip html under the format's safety and compatibility rules.

    Example:
        Exercise  extract roundtrip html through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param workdir: Value supplied for workdir under the utility contract.
    :param mobi_path: Value supplied for mobi path under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    with mobi_path.open("rb") as stream:
        out = MOBIInput(None).convert(stream, _mobi_input_opts(), "mobi", _Log(), {})
    opf_path = Path(out) if Path(out).is_absolute() else workdir / out
    assert opf_path.exists()
    ET.parse(opf_path)

    html_root = opf_path.parent
    html_candidates = sorted(
        list(html_root.rglob("*.html")) + list(html_root.rglob("*.xhtml")), key=lambda p: p.stat().st_size
    )
    assert html_candidates, "No extracted HTML files found after MOBIInput roundtrip"
    return html_candidates[-1].read_text(encoding="utf-8", errors="replace")


def test_mobi_output_end_to_end_unicode_torture_old_mode(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Perform the test mobi output end to end unicode torture old mode operation under explicit file-format and conversion rules.

    Example:
        Exercise test mobi output end to end unicode torture old mode through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    _install_customize_ui_stub(monkeypatch)

    workdir = tmp_path / "mobi_unicode_old"
    workdir.mkdir()
    monkeypatch.chdir(workdir)

    oeb = _load_oeb(_write_unicode_oeb_dir(workdir))
    out = workdir / "unicode_torture_old.mobi"
    MOBIOutput(None).convert(oeb, str(out), None, _mobi_output_opts(mode="old"), _Log())

    assert out.exists()
    assert out.stat().st_size > 4096

    roundtrip_html = unicodedata.normalize("NFC", _extract_roundtrip_html(workdir, out))
    probes = [
        "naïve",
        "Καλημέρα",
        "مرحبا",
        "Здравствуйте",
        "漢字",
        "🙂",
    ]
    hits = sum(1 for p in probes if unicodedata.normalize("NFC", p) in roundtrip_html)
    assert hits >= 4


def test_mobi_output_handles_lone_surrogate_by_replacement(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Perform the test mobi output handles lone surrogate by replacement operation under explicit file-format and conversion rules.

    Example:
        Exercise test mobi output handles lone surrogate by replacement through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    _install_customize_ui_stub(monkeypatch)

    workdir = tmp_path / "mobi_surrogate"
    workdir.mkdir()
    monkeypatch.chdir(workdir)

    oeb = _load_oeb(_write_unicode_oeb_dir(workdir))
    oeb.metadata.title[0].value = str(oeb.metadata.title[0]) + "\ud800"

    out = workdir / "unicode_surrogate_old.mobi"
    MOBIOutput(None).convert(oeb, str(out), None, _mobi_output_opts(mode="old"), _Log())

    assert out.exists()
    assert out.stat().st_size > 4096

    html = _extract_roundtrip_html(workdir, out)
    assert "\ud800" not in html


def test_mobi_output_new_mode_fails_cleanly_without_cssutils(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Perform the test mobi output new mode fails cleanly without cssutils operation under explicit file-format and conversion rules.

    Example:
        Exercise test mobi output new mode fails cleanly without cssutils through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: None; the operation mutates state, writes output or performs cleanup in
        place.
    """
    _install_customize_ui_stub(monkeypatch)

    workdir = tmp_path / "mobi_new_mode"
    workdir.mkdir()
    monkeypatch.chdir(workdir)
    oeb = _load_oeb(_write_unicode_oeb_dir(workdir))
    out = workdir / "unicode_torture_new.mobi"

    try:
        MOBIOutput(None).convert(oeb, str(out), None, _mobi_output_opts(mode="new"), _Log())
    except RuntimeError as exc:
        assert "cssutils" in str(exc).lower()
    else:
        assert out.exists()
        assert out.stat().st_size > 4096


def test_mobi_output_old_mode_is_deterministic_with_frozen_runtime(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Perform the test mobi output old mode is deterministic with frozen runtime operation under explicit file-format and conversion rules.

    Example:
        Exercise test mobi output old mode is deterministic with frozen runtime through a consuming regression::

            python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


    :param tmp_path: Value supplied for tmp path under the utility contract.
    :param monkeypatch: Value supplied for monkeypatch under the utility contract.
    :return: The normalized value, metadata record, path, stream result or collection
        described above.
    """
    _install_customize_ui_stub(monkeypatch)

    import LiuXin_alpha.file_formats.mobi.writer2.main as writer2_main
    import LiuXin_alpha.file_formats.oeb.base as oeb_base
    import LiuXin_alpha.file_formats.oeb.reader as oeb_reader

    freeze_package_version(monkeypatch, oeb_base, oeb_reader)
    monkeypatch.setattr(writer2_main.random, "randint", lambda a, b: 0x12345678)
    monkeypatch.setattr(writer2_main.time, "time", lambda: 946684800.0)  # 2000-01-01T00:00:00Z
    freeze_uuid4(monkeypatch, "11111111-2222-3333-4444-555555555555")

    input_dir = tmp_path / "mobi_det_input"
    input_dir.mkdir()
    opf_path = _write_unicode_oeb_dir(input_dir)

    def render_once(name: str) -> bytes:
        """
        Perform the render once operation under explicit file-format and conversion rules.

        Example:
            Exercise test mobi output old mode is deterministic with frozen runtime.render once through a consuming regression::

                python -m pytest -q tests/file_formats/mobi/test_mobi_output_end_to_end_and_unicode_torture.py


        :param name: Field, file, function or resource name addressed by the operation.
        :return: The normalized value, metadata record, path, stream result or collection
            described above.
        """
        run_dir = tmp_path / name
        run_dir.mkdir()
        monkeypatch.chdir(run_dir)
        oeb = _load_oeb(opf_path)
        # EXTH date/timestamp fields must be stable to get byte-identical containers.
        oeb.metadata.clear("date")
        oeb.metadata.add("date", "2001-02-03T00:00:00+00:00")
        oeb.metadata.clear("timestamp")
        oeb.metadata.add("timestamp", "2001-02-03T00:00:00+00:00")
        out = run_dir / "deterministic.mobi"
        MOBIOutput(None).convert(oeb, str(out), None, _mobi_output_opts(mode="old"), _Log())
        return out.read_bytes()

    first = assert_bytes_deterministic(
        render_once,
        run_names=("det_run_1", "det_run_2"),
    )
    assert len(first) > 4096
    # The source OPF's description and language reach the EXTH records since the OPF 2
    # book metadata stopped dropping them; the language no longer follows the locale.
    # The text is PalmDOC-compressed, so the digest also moves with the cPalmdoc codec.
    # The language record (EXTH 524) holds the two-letter code, "en", as calibre writes it,
    # since lang_as_iso639_1 stopped returning ISO 639-2 codes.
    digest = sha256_hex(first)
    assert digest == "18a069b34d324cba722f9ae87faa7eb497e42ff103324e20b9f52041a39460d8", f"sha256 {digest}"
