"""
Search a few copied columns, and keep the copies right as the catalogue changes.

Example:
    python -m pytest -q tests/databases/caches/test_search_copies.py
"""

import pytest

from LiuXin_alpha.caches.api import CacheQuery
from LiuXin_alpha.caches.cache import create_cache
from LiuXin_alpha.catalog.catalog import Catalog
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.databases.caches.test_rows_on_demand import (
    _stack,
    both as both,
    held_tables,
    ids_of,
    library as library,
)
from tests.support.cache_rows import hold_every_row

QUERIES = ("emma", "tag:novel", "tag:regency", "not tag:novel", "title:emma")


@pytest.fixture
def reads(monkeypatch):
    """List every table read for a search."""
    from LiuXin_alpha.caches.cache_plugins.schema_backed.storage_cache import (
        SchemaBackedStorageCache,
    )

    seen = []
    read = SchemaBackedStorageCache.read_columns

    def note(storage, table, columns):
        seen.append(table.table)
        return read(storage, table, columns)

    monkeypatch.setattr(SchemaBackedStorageCache, "read_columns", note)
    return seen


def search(db, cache, words):
    """Find the Works for some words."""
    return ids_of(cache.query(Catalog(db).search.compile(words)))


def copies(cache):
    """Give everything copied for searches, with links in a fixed order."""
    storage = cache.storage
    columns = {
        name: table._copies.columns
        for name, table in storage.main_tables.items()
        if table._copies.columns
    }
    links = {
        key: {end: sorted(found, key=repr) for end, found in view.links_back().items()}
        for key, view in storage.link_tables.items()
        if view._copies is not None
    }
    return columns, links


def check_copies(db, cache):
    """Compare the copies, and what is found with them, with those of a new cache."""
    fresh = create_cache(db)
    for words in QUERIES:
        assert search(db, cache, words) == search(db, fresh, words), words
    assert copies(cache) == copies(fresh)
    fresh.close()


def test_a_search_holds_no_table_and_reads_each_once(both, library, reads):
    held, asking, works, _ = both
    assert search(library, asking, "tag:novel") == works[:2]
    assert not held_tables(asking)
    for words in QUERIES:
        assert search(library, asking, words) == search(library, held, words)
    assert not held_tables(asking)
    assert "works" in reads
    once = len(reads)
    asking._query_engine.reset()
    for words in QUERIES:
        search(library, asking, words)
    assert len(reads) == once


def test_a_word_search_reads_each_table_once(both, library, reads):
    _, asking, _, _ = both
    search(library, asking, "emma")
    mains = [name for name in reads if name in asking.storage.main_tables]
    assert len(mains) == len(set(mains))


@pytest.mark.parametrize("hold", [False, True], ids=["deferred", "held"])
def test_copies_follow_the_change_log(both, library, reads, hold):
    _, asking, works, api = both
    if hold:
        hold_every_row(asking)
    for words in QUERIES:
        search(library, asking, words)
    before = len(reads)
    [regency] = [
        tag
        for tag, text in copies(asking)[0]["tags"]["tag"].items()
        if text == "Regency"
    ]
    api.works.update(works[0], {"title": "Draft"})
    api.works.add_tag(works[3], text="Novel")
    api.works.remove_tag(works[1], regency)
    later = _stack(api, "Emma, later").work_id
    asking.catch_up()
    assert later in search(library, asking, "emma")
    assert works[0] not in search(library, asking, "title:emma")
    assert works[3] in search(library, asking, "tag:novel")
    assert not search(library, asking, "tag:regency")
    assert len(reads) == before, "a change must not make a search read tables again"
    check_copies(library, asking)


@pytest.mark.parametrize("commit", [False, True], ids=["undone", "committed"])
def test_copies_made_in_a_transaction_are_forgotten_when_it_ends(both, library, commit):
    _, asking, works, _ = both

    class Undo(Exception):
        pass

    try:
        with library.macros.transaction():
            library.macros.update_row("works", works[2], {"work_title": "Draft"})
            assert search(library, asking, "draft") == [works[2]]
            if not commit:
                raise Undo
    except Undo:
        pass
    assert bool(search(library, asking, "draft")) is commit
    check_copies(library, asking)


@pytest.mark.parametrize("commit", [False, True], ids=["undone", "committed"])
def test_copies_survive_a_transaction_which_changes_rows(both, library, commit):
    _, asking, works, _ = both
    for words in QUERIES:
        search(library, asking, words)

    class Undo(Exception):
        pass

    try:
        with library.macros.transaction():
            library.macros.update_row("works", works[2], {"work_title": "Draft"})
            asking.storage.get_main_table("works").forget_answers()
            assert asking.get("works", works[2]).value.values["work_title"] == "Draft"
            if not commit:
                raise Undo
    except Undo:
        pass
    asking.catch_up()
    assert bool(search(library, asking, "draft")) is commit
    check_copies(library, asking)
