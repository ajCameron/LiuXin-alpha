"""
Keep the snapshot cache affordable in a large library.

A load used to work out every field of every relation, thousands of them, and index every
column, whether or not anybody read them; and linking one file to its book re-read every
link in the library. With 10,000 books an import then took 18 seconds for each new one.
"""

from __future__ import annotations

from shutil import copyfile

import pytest

from LiuXin_alpha.caches.cache import create_cache
from LiuXin_alpha.caches.metadata import MetadataAPI
from LiuXin_alpha.catalog.catalog import Catalog
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.storage.storage_manager.database_repository import (
    DatabaseStorageMetadataRepository,
)
from tests.databases.caches.test_change_log_catch_up import (
    OPTIONS,
    _fresh_snapshot,
    _snapshot,
    _stack,
)
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)


@pytest.fixture
def library(metadata_template, tmp_path):
    """Open a catalogue with one book and a loaded snapshot cache."""
    path = tmp_path / "library.sqlite"
    copyfile(metadata_template, path)
    with Database(metadata={"database_path": str(path)}, **OPTIONS) as db:
        cache = create_cache(db, "schema_backed")
        api = MetadataAPI(Catalog(db), cache=cache)
        book = _stack(api, "First")
        tag = api.works.add_tag(book.work_id, text="Fantasy").result
        cache.reload()
        yield db, cache, api, book, tag
        cache.close()


def _worked_out(cache):
    """Name the relation fields whose values exist."""
    return {
        key
        for key, field in cache.storage._field_objects.items()
        if getattr(field, "_projection", None) is not None
        or getattr(field, "_values", None) is not None
    }


def test_loading_works_out_no_field_and_indexes_no_column(library):
    _, cache, _, book, tag = library
    assert _worked_out(cache) == set()
    assert all(not t._value_indexes for t in cache.storage.main_tables.values())

    field = cache.storage.get_field("works.tags.tag")
    assert field.ids_values_map == {book.work_id: ("Fantasy",)}
    assert field.get_src_ids_from_value("Fantasy") == [book.work_id]
    assert _worked_out(cache) == {"works.tags.tag"}

    works = cache.storage.get_main_table("works")
    assert works.get_ids_for_value("work_title", "First") == {book.work_id}
    assert set(works._value_indexes) == {"work_title"}
    with pytest.raises(KeyError):
        works.get_ids_for_value("no_such_column", "First")


def test_what_is_in_use_follows_each_change(library):
    """A field or index first read before a change shows the same as one read after."""
    db, cache, api, book, tag = library
    titles = cache.storage.get_field("works.work_title")
    tags = cache.storage.get_field("works.tags.tag")
    works = cache.storage.get_main_table("works")
    assert titles.get_value_from_id(book.work_id) == "First"
    assert tags.ids_values_map and works.get_ids_for_value("work_title", "First")

    second = _stack(api, "Second")
    api.works.add_tag(second.work_id, tag_id=tag)
    api.works.update(book.work_id, {"title": "Renamed"})
    api.tags.update(tag, {"name": "Fable"})
    cache.catch_up()

    assert titles.get_value_from_id(book.work_id) == "Renamed"
    assert tags.ids_values_map == {
        book.work_id: ("Fable",),
        second.work_id: ("Fable",),
    }
    assert works.get_ids_for_value("work_title", "First") == set()
    assert works.get_ids_for_value("work_title", "Renamed") == {book.work_id}
    assert _snapshot(cache) == _fresh_snapshot(db, "schema_backed")


def test_a_returned_row_or_value_is_a_copy(library):
    _, cache, _, book, _ = library
    works = cache.storage.get_main_table("works")
    works.get_row_snapshot(book.work_id)["work_title"] = "Scribble"
    cache.storage.get_field("works.tags.tag").ids_values_map.clear()
    assert works.get_cell(book.work_id, "work_title") == "First"
    assert cache.storage.get_field("works.tags.tag").ids_values_map


@pytest.mark.parametrize("logged", [True, False])
def test_linking_a_file_reads_one_link_where_the_log_allows_it(
    library, monkeypatch, logged
):
    db, cache, api, book, _ = library
    repository = DatabaseStorageMetadataRepository(db, cache=cache)
    asset = db.macros.insert_row("digital_assets", {"digital_asset_name": "a.epub"})
    cache.catch_up()
    if not logged:
        cache._change_cursor = None  # As in a catalogue without the change log.
    reloaded = []
    original = cache.storage.reload_link_table
    monkeypatch.setattr(
        cache.storage,
        "reload_link_table",
        lambda *key, **kwargs: (reloaded.append(key), original(*key, **kwargs)),
    )

    item = book.item_ids[0]
    db.macros.insert_row(
        "digital_asset_item_links",
        {
            "digital_asset_item_link_item_id": item,
            "digital_asset_item_link_digital_asset_id": asset,
            "digital_asset_item_link_type": "primary_payload",
        },
    )
    repository._note_linked(("items", "digital_assets"), ("digital_assets", "items"))

    links = cache.link_records("items", item, "digital_assets")
    assert [
        record.values["digital_asset_item_link_digital_asset_id"] for record in links
    ] == [asset]
    assert bool(reloaded) is not logged
    assert _snapshot(cache) == _fresh_snapshot(db, "schema_backed")
