"""Browsing shows any page of a library of any size, and reads little more than the page."""

from types import SimpleNamespace

import pytest

from LiuXin_alpha.catalog.retrieval.hydration import (
    CacheMetadataReadSource,
    DatabaseMetadataReadSource,
)
from LiuXin_alpha.core.factory import create_core
from LiuXin_alpha.core.program_services import browse_pages, browse_rows
from LiuXin_alpha.databases.ordered_pages import (
    PageRequest,
    count_linked,
    read_ordered_page,
)

TITLES = ["beta", "Alpha", "Straße", "alpha", "Émile", "STRASSE two", "Zeta", "gamma"]


@pytest.fixture(scope="module")
def library(tmp_path_factory):
    """Fill one catalogue with Works, Tags and more authors than a query returns at once."""
    folder = tmp_path_factory.mktemp("browse")
    core = create_core(
        database_path=folder / "library.sqlite",
        create=True,
        cache_type="schema_backed",
        enable_maintenance=False,
    )
    database = core.services.database
    macros = database.macros
    with macros.transaction():
        works = [macros.insert_row("works", {"work_title": title}) for title in TITLES]
        people = [
            macros.insert_row(
                "agents",
                {"agent_canonical_name": f"Person {n:04}", "agent_type": "person"},
            )
            for n in range(1_005)
        ]
        for person in people[:3]:
            macros.insert_row("human_agents", {"human_agent_agent_id": person})
        tags = [macros.insert_row("tags", {"tag": name}) for name in ("Few", "Many")]
        for tag, members in zip(tags, (works[:2], works[1:]), strict=True):
            for place, work in enumerate(members):
                macros.insert_row(
                    "tag_work_links",
                    {
                        "tag_work_link_tag_id": tag,
                        "tag_work_link_work_id": work,
                        "tag_work_link_priority": place,
                    },
                )
    core.services.cache.catch_up()
    yield SimpleNamespace(
        core=core, database=database, works=works, tags=tags, people=people
    )
    core.shutdown()


@pytest.fixture(params=["cache", "database"])
def ask(library, request, monkeypatch):
    """Ask Core, whose rows come from the cache or straight from the database."""
    services = library.core.services
    source = (
        CacheMetadataReadSource(services.cache, library.database)
        if request.param == "cache"
        else DatabaseMetadataReadSource(library.database)
    )
    monkeypatch.setattr(services, "_read_source", source)

    def whole_table(*args, **kwargs):
        raise AssertionError("A page read a whole table")

    monkeypatch.setattr(source, "get_all_rows", whole_table, raising=False)
    return lambda name, **payload: library.core.query(name, payload)


def _titles(result):
    return [record["title"] for record in result["records"]]


@pytest.mark.parametrize("ascending", [True, False])
@pytest.mark.parametrize("sort", ["title", "recent"])
def test_pages_join_into_the_whole_list_in_order(library, ask, sort, ascending):
    pages = [
        ask("browse.works", sort=sort, ascending=ascending, limit=3, offset=offset)
        for offset in (0, 3, 6, 9)
    ]
    assert [page["total_count"] for page in pages] == [len(TITLES)] * 4
    assert [page["complete"] for page in pages] == [False, False, True, True]
    found = [record["work_id"] for page in pages for record in page["records"]]
    expected = sorted(
        library.works,
        key=lambda work: (
            TITLES[library.works.index(work)].casefold() if sort == "title" else "",
            work,
        ),
        reverse=not ascending,
    )
    assert found == expected


def test_text_is_found_whatever_its_case(library, ask):
    assert _titles(ask("browse.works", text="strasse")) == ["Straße", "STRASSE two"]
    page = ask("browse.category.items", category="all", text="STRASSE", limit=1)
    assert (page["total_count"], page["complete"]) == (2, False)
    assert ask("browse.works", text="nowhere")["total_count"] == 0


def test_a_category_shows_only_its_works(library, ask):
    few, many = library.tags
    result = ask("browse.works", category="tags", category_id=few)
    assert _titles(result) == ["Alpha", "beta"]
    result = ask("browse.works", category="tags", category_id=many, limit=2, offset=2)
    assert result["total_count"] == len(TITLES) - 1
    assert _titles(result) == ["gamma", "Straße"]
    assert ask("browse.works", category="tags", category_id=999_999)["records"] == []
    person = library.people[0]
    assert ask("browse.works", category="authors", category_id=person)["records"] == []


def test_tags_carry_and_sort_by_their_number_of_works(library, ask):
    result = ask("browse.category.items", category="tags", sort="popularity")
    assert [(row["label"], row["work_count"]) for row in result["records"]] == [
        ("Few", 2),
        ("Many", len(TITLES) - 1),
    ]
    result = ask(
        "browse.category.items", category="tags", sort="popularity", ascending=False
    )
    assert [row["label"] for row in result["records"]] == ["Many", "Few"]


def test_every_author_is_listed_once(library, ask):
    """There were three faults: a cut at 1,000, each person twice, and the row for "none"."""
    entry = ask("browse.categories", category="authors")["categories"][0]
    assert (entry["count"], entry["tables"]) == (1_005, ["agents"])
    names = []
    for offset in (0, 1_000):
        page = ask(
            "browse.category.items", category="authors", limit=1_000, offset=offset
        )
        assert page["total_count"] == 1_005
        names += [row["label"] for row in page["records"]]
    assert names == [f"Person {n:04}" for n in range(1_005)]


def test_series_without_any_is_empty(ask):
    assert ask("browse.categories", category="series")["categories"][0]["count"] == 0
    assert ask("browse.category.items", category="series")["records"] == []


def test_a_row_the_cache_does_not_have_yet_comes_from_the_database(
    library, monkeypatch
):
    source = CacheMetadataReadSource(library.core.services.cache, library.database)
    monkeypatch.setattr(library.core.services, "_read_source", source)
    monkeypatch.setattr(source, "get_row_from_id", lambda table, row_id: None)
    page = browse_pages.read_page(
        library.core, "works", browse_pages.Browse("text", False, 2, 0)
    )
    assert [row["work_title"] for row in page.rows] == ["Alpha", "alpha"]


def test_showing_one_work_does_not_search_the_schema_for_it(library, ask, monkeypatch):
    def guess(*args):
        raise AssertionError("The Work's table was guessed")

    monkeypatch.setattr(browse_rows, "_ranked_candidates", guess)
    result = ask("browse.work", work_id=library.works[1])
    assert result["work"]["title"] == "Alpha"
    assert sorted(tag["name"] for tag in result["work"]["tags"]) == ["Few", "Many"]


def test_a_source_without_pages_is_read_whole(library, monkeypatch):
    source = CacheMetadataReadSource(
        library.core.services.cache, library.database, allow_database_fallback=False
    )
    monkeypatch.setattr(library.core.services, "_read_source", source)
    assert (
        browse_pages.read_page(
            library.core, "works", browse_pages.Browse("text", False, 2, 0)
        )
        is None
    )
    result = library.core.query("browse.works", {"limit": 2})
    assert (_titles(result), result["total_count"]) == (["Alpha", "alpha"], 8)
    result = library.core.query(
        "browse.category.items", {"category": "authors", "offset": 1_004}
    )
    assert [row["label"] for row in result["records"]] == ["Person 1004"]


def test_a_page_of_files_loads_no_others(library, monkeypatch):
    storage = library.core.services.library.storage
    macros = library.database.macros
    for number in range(5):
        macros.insert_row(
            "digital_assets",
            {
                "digital_asset_name": f"{number}.epub",
                "digital_asset_size_bytes": number,
                "digital_asset_hash_sha256": f"{number}" * 64,
            },
        )
    library.core.services.cache.catch_up()
    everything = [
        asset.digital_asset_id for asset in storage.iter_digital_asset_records()
    ]

    def whole_table():
        raise AssertionError("A page loaded every Asset")

    monkeypatch.setattr(storage._assets, "_load_all", whole_table)
    page = library.core.query("storage.files.list", {"limit": 2, "offset": 2})
    assert [asset["digital_asset_id"] for asset in page["files"]] == everything[2:4]
    assert page["total_count"] == len(everything)


def test_ordering_needs_known_columns_and_a_relation(library):
    macros = library.database.macros
    with pytest.raises(Exception, match="no_such"):
        read_ordered_page(macros, PageRequest("works", "no_such"))
    with pytest.raises(ValueError, match="relation"):
        read_ordered_page(macros, PageRequest("works", "work_title", order="links"))
    link = library.database.driver_wrapper.get_link_spec("tags", "works")
    assert count_linked(macros, link, []) == {}
    assert read_ordered_page(
        macros, PageRequest("works", "work_title", limit=0)
    ) == read_ordered_page(macros, PageRequest("works", "work_title", offset=99))
