"""
Leave tables in the database, and give the same answers as when they are in memory.

One cache holds every row and another holds none. Whatever is asked about particular rows,
both must agree, and the second must still hold none afterwards.

Example:
    python -m pytest -q tests/databases/caches/test_rows_on_demand.py
"""

from __future__ import annotations

from shutil import copyfile

import pytest

from LiuXin_alpha.caches.api import (
    CacheFilterOperator,
    CachePredicate,
    CacheQuery,
    CacheRelation,
    CacheSort,
)
from LiuXin_alpha.caches.cache import create_cache
from LiuXin_alpha.caches.cache_plugins.schema_backed import first_use
from LiuXin_alpha.caches.metadata import MetadataAPI
from LiuXin_alpha.catalog.catalog import Catalog
from LiuXin_alpha.databases.database import Database
from tests.databases.caches.test_change_log_catch_up import OPTIONS, _snapshot, _stack
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.support.cache_rows import hold_every_row

EQ, IN = CacheFilterOperator.EQ, CacheFilterOperator.IN


def fill(db):
    """Make four Works: two share a Tag, one has two Tags, and one has nothing."""
    api = MetadataAPI(Catalog(db))
    works = [_stack(api, title).work_id for title in ("Emma", "emma", "Lady Susan")]
    works.append(api.works.create({"title": "Alone"}).result)
    for work, tag in ((0, "Novel"), (1, "Novel"), (1, "Regency"), (2, "Letters")):
        api.works.add_tag(works[work], text=tag)
    return api, works


def held_tables(cache):
    """Name the tables and link views whose every row is in memory."""
    storage = cache.storage
    tables = (*storage.main_tables.values(), *storage.link_tables.values())
    return {table.table for table in tables if table.rows_held}


def ids_of(result):
    """Give the row IDs of a query's records, in order."""
    return [record.row_id for record in result.records]


@pytest.fixture
def library(metadata_template, tmp_path):
    """Open a small catalogue."""
    path = tmp_path / "library.sqlite"
    copyfile(metadata_template, path)
    with Database(metadata={"database_path": str(path)}, **OPTIONS) as db:
        yield db


@pytest.fixture
def both(library):
    """Give a cache holding every row, one holding none, and the Works in them."""
    api, works = fill(library)
    held, asking = hold_every_row(create_cache(library)), create_cache(library)
    assert "works" in held_tables(held) and not held_tables(asking)
    yield held, asking, works, api
    held.close()
    asking.close()


def check_rows_agree(held, asking):
    """Compare every row of every table, one absent row, and every link both ways."""
    for name, known in held.storage.main_tables.items():
        table = asking.storage.main_tables[name]
        for row_id in known.row_ids:
            row = known.get_row_snapshot(row_id)
            found = table.get_row_snapshot(row_id)
            assert found == row
            assert [type(value) for value in found.values()] == [
                type(value) for value in row.values()
            ]
            assert table.has_id(row_id)
            assert table.get_cell(row_id, known.id_column) == row_id
        assert not table.has_id(987654)
        for read in (table.get_row_snapshot, table.get_row):
            with pytest.raises(KeyError):
                read(987654)
    for key, known in held.storage.link_tables.items():
        view = asking.storage.link_tables[key]
        assert view.table_type == known.table_type, key
        ends = held.storage.main_tables[key[0]], held.storage.main_tables[key[1]]
        for source in (*ends[0].row_ids, 987654):
            for ordered in (False, True):
                assert view.get_links_for_src(
                    source, require_ordering=ordered
                ) == known.get_links_for_src(source, require_ordering=ordered)
            assert view.has_dst(source) == known.has_dst(source)
            for target in known.get_dst_ids(source):
                assert view.get_links(source, target) == known.get_links(source, target)
        for target in ends[1].row_ids:
            assert view.get_src_ids(target) == known.get_src_ids(target)
    assert not held_tables(asking)


def test_opening_a_library_reads_no_rows(library, monkeypatch):
    fill(library)
    monkeypatch.setattr(
        type(library.driver_wrapper),
        "get_all_rows",
        lambda *args, **options: pytest.fail("a whole table was read"),
    )
    cache = create_cache(library)
    cache.reload_data()
    cache.catch_up()
    assert not held_tables(cache)
    cache.close()


def test_rows_and_links_agree(both):
    held, asking, _, _ = both
    check_rows_agree(held, asking)


def test_fields_agree_about_one_row(both):
    held, asking, works, _ = both
    checked = 0
    for key, known in held.storage.fields.items():
        field = asking.storage.get_field(key)
        for getter in (
            "get_value_from_id",
            "get_value_from_src_id",
            "get_values_from_src_id",
        ):
            if hasattr(known, getter):
                for work in (*works, 987654):
                    answer = getattr(field, getter)(work)
                    assert answer == getattr(known, getter)(work), (key, getter)
                    checked += 1
    assert checked > 100
    for value in ("Novel", "novel", "Nothing", None, 3, ["Novel"]):
        for key in ("works.tags.tag", "tags.works.work_title"):
            assert asking.storage.get_field(key).get_src_ids_from_value(
                value
            ) == held.storage.get_field(key).get_src_ids_from_value(value)


@pytest.mark.parametrize(
    "predicate",
    [
        CachePredicate("work_title", EQ, "Emma"),
        CachePredicate("work_title", IN, ("Alone", "emma", "None")),
        CachePredicate("work_title", EQ, 7),
        CachePredicate("work_title", EQ, None),
        CachePredicate("work_id", EQ, 2),
        CachePredicate("work_id", EQ, "2"),
        CachePredicate("work_id", EQ, 2.0),
        CachePredicate("work_id", EQ, True),
        CachePredicate("work_id", EQ, 2**80),
        CachePredicate("works.tags.tag", EQ, "Novel"),
    ],
    ids=repr,
)
def test_exact_filters_agree(both, predicate):
    held, asking, _, _ = both
    query = CacheQuery(
        table="works",
        predicates=(predicate,),
        sort=(CacheSort("work_title", ascending=False),),
    )
    found = asking.query(query)
    assert ids_of(found) == ids_of(held.query(query))
    assert found.records == held.query(query).records


def test_what_is_linked_to_a_row_is_found_without_reading_the_rest(both):
    held, asking, works, _ = both
    [tag] = ids_of(
        held.query(
            CacheQuery(table="tags", predicates=(CachePredicate("tag", EQ, "Novel"),))
        )
    )
    query = CacheQuery(table="works", relation=CacheRelation("tags", (tag, 987654)))
    assert ids_of(asking.query(query)) == works[:2]
    assert asking.query(query).records == held.query(query).records
    related = asking.related("works", works, "tags").records
    assert related == held.related("works", works, "tags").records
    assert not held_tables(asking)


def test_answers_follow_the_change_log(both, library):
    _, asking, works, api = both
    _snapshot_of_rows(asking)
    api.works.update(works[0], {"title": "Emma, again"})
    api.works.add_tag(works[3], text="Novel")
    [regency] = ids_of(
        asking.query(
            CacheQuery(table="tags", predicates=(CachePredicate("tag", EQ, "Regency"),))
        )
    )
    api.works.remove_tag(works[1], regency)
    api.works.update(works[2], {"title": "Susan"})
    _stack(api, "Later")
    asking.catch_up()
    fresh = hold_every_row(create_cache(library))
    check_rows_agree(fresh, asking)
    fresh.close()


def _snapshot_of_rows(cache):
    """Ask about every row by ID, so that the cache has an answer to each."""
    for table in cache.storage.main_tables.values():
        table.gather(range(1, 60))
    for view in cache.storage.link_tables.values():
        view.gather(range(1, 60))
        view.gather(range(1, 60), to=True)
    assert not held_tables(cache)


def test_reading_every_row_then_agrees_and_is_kept_right(both, library):
    _, asking, works, api = both
    asking.storage.get_main_table("works").hold_rows()
    api.works.update(works[0], {"title": "Emma, again"})
    asking.catch_up()
    assert held_tables(asking) == {"works"}
    fresh = create_cache(library)
    assert _snapshot(asking) == _snapshot(fresh)
    fresh.close()


@pytest.mark.parametrize("whole", [False, True], ids=["one row", "every row"])
@pytest.mark.parametrize("commit", [False, True], ids=["undone", "committed"])
def test_rows_read_in_a_transaction_are_forgotten_when_it_ends(
    both, library, whole, commit
):
    _, asking, works, _ = both
    query = CacheQuery(
        table="works", predicates=(CachePredicate("work_title", EQ, "Draft"),)
    )

    class Undo(Exception):
        pass

    try:
        with library.macros.transaction():
            library.macros.update_row("works", works[0], {"work_title": "Draft"})
            if whole:
                asking.storage.get_main_table("works").hold_rows()
            title = asking.get("works", works[0]).value.values["work_title"]
            assert title == "Draft"
            assert ids_of(asking.query(query)) == [works[0]]
            assert asking.storage.get_cached_value(works[0], "works.work_title") == title
            if not commit:
                raise Undo
    except Undo:
        pass
    assert not held_tables(asking)
    title = "Draft" if commit else "Emma"
    assert asking.get("works", works[0]).value.values["work_title"] == title
    assert asking.storage.get_cached_value(works[0], "works.work_title") == title
    assert ids_of(asking.query(query)) == ([works[0]] if commit else [])


def test_rows_read_in_a_read_only_transaction_are_kept(both, library):
    _, asking, works, _ = both
    with library.macros.read_transaction():
        asking.storage.get_main_table("works").hold_rows()
        assert asking.get("works", works[0]).value is not None
    assert held_tables(asking) == {"works"}


def test_asking_for_most_of_a_table_reads_it_all(both, monkeypatch):
    held, asking, works, _ = both
    for module in ("single_table", "link_tables.link_table"):
        monkeypatch.setattr(
            f"LiuXin_alpha.caches.cache_plugins.schema_backed.storage_tables.{module}"
            ".FEW_ROWS",
            2,
        )
    table = asking.storage.get_main_table("works")
    table.gather(works[:2])
    assert not table.rows_held
    table.gather(works[:3])
    assert table.rows_held
    view = asking.storage.get_link_table("works", "tags")
    view.gather(works[:3])
    assert view.rows_held
    assert view.get_dst_ids(works[1]) == held.storage.get_link_table(
        "works", "tags"
    ).get_dst_ids(works[1])


def test_only_so_many_answers_are_kept(both, monkeypatch):
    _, asking, works, _ = both
    monkeypatch.setattr(first_use, "KEEP_LIMIT", 2)
    table = asking.storage.get_main_table("works")
    for work in works:
        assert table.has_id(work)
        assert len(table._answers) <= 2
    assert not table.rows_held
