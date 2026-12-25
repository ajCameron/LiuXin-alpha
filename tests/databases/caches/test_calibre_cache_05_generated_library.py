"""
Check legacy cache initialization against a generated nonempty Calibre library.

These tests are required compatibility coverage on the current schema.

Example:
    Run with pytest::

        python -m pytest -q tests/databases/caches/test_calibre_cache_05_generated_library.py
"""

from __future__ import annotations

from pathlib import Path

import pytest

from LiuXin_alpha.utils.calibre_compat.caches.calibre.cache import CalibreCache
from LiuXin_alpha.utils.calibre_compat.caches.calibre.library_backend import (
    CalibreLibraryBackend,
)


def test_cache_init_on_generated_calibre_library(provision_populated_calibre_library):
    """
    Add a book with an EPUB, author, and tag to a generated library and check cache initialization exposes title.

    Example:
        Run the owning tests with pytest::

            python -m pytest -q tests/databases/caches/test_calibre_cache_05_generated_library.py::test_cache_init_on_generated_calibre_library


    :param tmp_path: Pytest-provided temporary directory for isolated database or TOML
        files.
    :param provision_populated_calibre_library: Fixture factory returning a library and
        mutable builder; owns generated library files.
    :return: None; failed expectations raise AssertionError.
    """
    lib, builder = provision_populated_calibre_library(name="calibre_lib_for_cache")

    # Make the library non-empty (exercises more init paths).
    builder.add_book(
        title="Cache Smoke",
        authors=["Constance Thrane"],
        formats={"EPUB": b"epub"},
        tags=["smoke"],
        languages=["eng", "fra"],
        publisher="Example Press",
        identifiers={"isbn": "9781234567897", "doi": "10.example/book"},
    )

    metadata_db = Path(lib.root) / "metadata.db"
    before = metadata_db.read_bytes()
    with CalibreLibraryBackend(lib.root) as backend:
        cache = CalibreCache(backend=backend)
        cache.init()

        assert "title" in cache.fields
        book = next(iter(cache.all_book_ids()))
        assert cache.field_for("title", book) == "Cache Smoke"
        assert list(cache.field_for("authors", book)) == ["Constance Thrane"]
        assert set(cache.field_for("tags", book)) == {"smoke"}
        assert cache.field_for("formats", book) == ("EPUB",)
        metadata = cache.get_metadata(book)
        assert metadata.title == "Cache Smoke"
        assert metadata.languages == ["eng", "fra"]
        assert metadata.publisher == "Example Press"
        assert metadata.get_identifiers() == {
            "isbn": "9781234567897",
            "doi": "10.example/book",
        }
        with pytest.raises(TypeError, match="read-only"):
            cache.set_field("title", {book: "Changed"})

    assert metadata_db.read_bytes() == before
