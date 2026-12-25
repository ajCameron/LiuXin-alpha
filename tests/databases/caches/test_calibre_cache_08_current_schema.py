"""Exercise nonempty FRBR projections and canonical writes through the legacy API."""

from __future__ import annotations

import pytest

from LiuXin_alpha.catalog.api.common import CatalogMutationError
from LiuXin_alpha.databases.custom_columns.native_service import CustomFieldService
from LiuXin_alpha.databases.custom_columns.native_types import OwnerRef
from LiuXin_alpha.utils.calibre_compat.caches.calibre.cache import CalibreCache
from LiuXin_alpha.utils.calibre_compat.custom_columns.facade import CustomColumns
from tests.databases.caches.test_calibre_cache_00_harness import (
    calibre_backend_db as calibre_backend_db,
)
from tests.databases.caches.test_calibre_cache_04_categories import _insert_minimal_book


def seed(db):
    """Keep Work and Expression IDs different to detect accidental identity aliasing."""
    db.driver_wrapper.execute("INSERT INTO works (work_title) VALUES ('Unrelated')")
    work = _insert_minimal_book(db, title="Projected title")
    expression = next(
        iter(db.driver_wrapper.execute("SELECT expression_id FROM expressions"))
    )[0]
    assert work != expression
    return work, expression


def test_projection_reads_expression_identity_and_custom_values(calibre_backend_db):
    db = calibre_backend_db
    work, book = seed(db)
    number = CustomColumns(
        db=db, field_metadata=db.field_metadata
    ).create_custom_column(
        label="words", name="Words", datatype="int", is_multiple=False, table="books"
    )
    service = CustomFieldService(db)
    assert service.get_field(number).attachment == "expressions"
    service.set_value(OwnerRef("expressions", book), number, 321)
    db.refresh_db_metadata()
    cache = CalibreCache(db)
    cache.init()
    assert cache.all_book_ids() == frozenset({book})
    assert cache.field_for("title", book) == "Projected title"
    assert cache.field_for("#words", book) == 321
    assert cache.get_metadata(book).title == "Projected title"
    assert cache.field_for("identifiers", book) == {}
    assert cache.set_field("#words", {book: 654}) == {book}
    assert service.get_value(OwnerRef("expressions", book), number) == 654
    assert cache.field_for("#words", book) == 654


def test_title_write_updates_expression_and_refreshes_cache(calibre_backend_db):
    db = calibre_backend_db
    work, book = seed(db)
    cache = CalibreCache(db)
    cache.init()
    assert cache.set_field("title", {book: "Override"}) == {book}
    assert cache.field_for("title", book) == "Override"
    assert (
        next(
            iter(
                db.driver_wrapper.execute(
                    "SELECT work_title FROM works WHERE work_id=?", (work,)
                )
            )
        )[0]
        == "Projected title"
    )
    assert (
        next(
            iter(
                db.driver_wrapper.execute(
                    "SELECT expression_title_override FROM expressions WHERE expression_id=?",
                    (book,),
                )
            )
        )[0]
        == "Override"
    )


def test_ambiguous_shared_work_write_preserves_cache_and_rows(calibre_backend_db):
    db = calibre_backend_db
    _, book = seed(db)
    db.driver_wrapper.execute(
        "INSERT INTO expression_work_links (expression_work_link_expression_id, expression_work_link_work_id) VALUES (?, 1)",
        (book,),
    )
    cache = CalibreCache(db)
    cache.init()
    title = cache.field_for("title", book)
    with pytest.raises(CatalogMutationError, match="select work_id explicitly"):
        cache.set_field("author_sort", {book: "Wrong owner"})
    assert cache.field_for("title", book) == title
    assert all(
        row[0] is None
        for row in db.driver_wrapper.execute("SELECT work_creator_sort FROM works")
    )


def test_reload_reads_external_canonical_writes(calibre_backend_db):
    db = calibre_backend_db
    _, book = seed(db)
    cache = CalibreCache(db)
    cache.init()
    db.driver_wrapper.execute(
        "UPDATE expressions SET expression_title_override=? WHERE expression_id=?",
        ("External change", book),
    )
    cache.reload_from_db()
    assert cache.get_metadata(book).title == "External change"
