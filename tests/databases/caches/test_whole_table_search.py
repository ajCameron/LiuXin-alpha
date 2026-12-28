"""Searching back from the matches finds what following every candidate's links does."""

import random
from shutil import copyfile

import pytest

from LiuXin_alpha.caches.api import CacheQuery
from LiuXin_alpha.caches.cache import create_cache
from LiuXin_alpha.caches.predicates import PredicateEvaluator
from LiuXin_alpha.caches.whole_table_search import WholeTableSearch, text_test
from LiuXin_alpha.catalog.catalog import Catalog
from LiuXin_alpha.databases.database import Database
from LiuXin_alpha.databases.db_types.query_types import (
    BooleanMatch,
    ComparisonMatch,
    CountMatch,
    ForeignMatch,
    IdentifierMatch,
    LinkedMatch,
    MissingSearchReference,
    TextMatch,
    ValueMatch,
)
from LiuXin_alpha.databases.search_functions import text_key
from tests.databases.caches.test_change_log_catch_up import OPTIONS
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)

WORDS = [
    "River",
    "river  house",
    "Straße",
    "STRASSE",
    "ﬁre",
    "Émile",
    "the\triver",
    "7",
]
QUERIES = [
    "river",
    "strasse",
    "fire",
    '"river house"',
    '"the river"',
    "zzqx",
    "=river",
    "tag:river",
    "tag:river and not title:river",
    "not tag:river",
    "author:river",
    "publisher:river or comment:strasse",
    "identifier:97",
    "item:river",
    "not (river or fire)",
]


def _isbn(number):
    """Return a valid ISBN for a small number."""
    body = f"979{number:09}"
    weighed = sum(int(d) * (3 if place % 2 else 1) for place, d in enumerate(body))
    return body + str(-weighed % 10)


@pytest.fixture(scope="module")
def library(metadata_template, tmp_path_factory):
    """Fill a catalogue at random, and load it into a snapshot cache."""
    path = tmp_path_factory.mktemp("whole-table") / "library.sqlite"
    copyfile(metadata_template, path)
    pick = random.Random(5)
    with Database(metadata={"database_path": str(path)}, **OPTIONS) as db:
        insert = db.macros.insert_row

        def text():
            return " ".join(pick.choices(WORDS, k=pick.randint(1, 2)))

        with db.macros.transaction():
            tags = [insert("tags", {"tag": f"{text()} {n}"}) for n in range(8)]
            agents = [
                insert(
                    "agents",
                    {"agent_canonical_name": f"{text()} {n}", "agent_type": "person"},
                )
                for n in range(8)
            ]
            order = 0
            for number in range(60):
                work = insert("works", {"work_title": text()})
                expression = insert(
                    "expressions", {"expression_title_override": text()}
                )
                manifestation = insert(
                    "manifestations", {"manifestation_subtitle": text()}
                )
                insert("items", {"item_manifestation_id": manifestation})
                comment = insert("comments", {"comment": text()})
                insert(
                    "entity_identifiers",
                    {
                        "entity_identifier_entity_type": "manifestation",
                        "entity_identifier_entity_id": manifestation,
                        "entity_identifier_scheme": "isbn13",
                        "entity_identifier_value": _isbn(number),
                    },
                )
                links = [
                    ("expression", expression, "work", work, None),
                    ("expression", expression, "manifestation", manifestation, None),
                    ("comment", comment, "work", work, None),
                    *(
                        ("tag", tag, "work", work, None)
                        for tag in pick.sample(tags, pick.randint(0, 3))
                    ),
                    *(
                        ("agent", agent, "work", work, pick.choice(["aut", "trl"]))
                        for agent in pick.sample(agents, pick.randint(0, 2))
                    ),
                ]
                for left, left_id, right, right_id, role in links:
                    if left == "comment" or pick.random() < 0.9:
                        order += 1
                        name = f"{left}_{right}_link"
                        row = {
                            f"{name}_{left}_id": left_id,
                            f"{name}_{right}_id": right_id,
                            f"{name}_priority": order,
                        }
                        if role:
                            row[f"{name}_type"] = role
                        insert(f"{name}s", row)
        cache = create_cache(db, "schema_backed")
        cache.load()
        yield db, Catalog(db), cache
        cache.close()


def _both(cache, table, predicate):
    """Return what each way of searching finds."""
    engine = cache._query_engine
    ids = engine._all_ids(table)
    forward = PredicateEvaluator(engine)
    forward.validate(table, predicate)
    forward.check_references(table, predicate, ids)
    return (
        WholeTableSearch(engine).matching(table, predicate),
        forward.evaluate(table, predicate, ids),
    )


@pytest.mark.parametrize("level", ["work", "expression", "manifestation", "item"])
def test_real_searches_find_the_same(library, level):
    _, catalog, cache = library
    sizes = set()
    for query in QUERIES:
        plan = catalog.search.compile(query, level=level)
        found, expected = _both(cache, plan.table, plan.where)
        assert found == expected, query
        sizes.add(len(found))
    assert len(sizes) > 5, "The library tells too few of these searches apart"


@pytest.mark.parametrize("seed", range(6))
def test_random_predicates_find_the_same(library, seed):
    db, _, cache = library
    pick = random.Random(seed)
    spec = db.driver_wrapper.get_link_spec
    leaves = {
        "works": lambda: pick.choice(
            [
                TextMatch(("work_title",), pick.choice(["river", "7", "house river"])),
                TextMatch(("work_title",), "strasse", exact=True),
                ComparisonMatch("work_id", pick.choice(["lt", "gte", "ne"]), 30),
                ComparisonMatch("work_original_year", "is_null", pick.random() < 0.5),
                ComparisonMatch("work_title", "prefix", "R"),
            ]
        ),
        "tags": lambda: TextMatch(("tag",), pick.choice(["river", "e"])),
        "agents": lambda: ValueMatch("agent_type", "person"),
        "comments": lambda: TextMatch(("comment",), "fire"),
    }

    def tree(table, depth):
        roll = pick.random()
        if depth and roll < 0.5:
            operator = pick.choice(["and", "or", "not"])
            count = 1 if operator == "not" else pick.randint(0, 3)
            return BooleanMatch(
                operator, tuple(tree(table, depth - 1) for _ in range(count))
            )
        if depth and roll < 0.85:
            if table != "works":
                return LinkedMatch(spec(table, "works"), tree("works", depth - 1))
            target = pick.choice(["tags", "agents", "comments"])
            role = {"link_type": "aut"} if target == "agents" else {}
            return LinkedMatch(spec(table, target), tree(target, depth - 1), **role)
        return leaves[table]()

    for _ in range(60):
        table = pick.choice(["works", "tags"])
        predicate = tree(table, 4)
        found, expected = _both(cache, table, predicate)
        assert found == expected, predicate


def test_a_reference_by_value_is_followed_back(library):
    _, _, cache = library
    subtitle = TextMatch(("manifestation_subtitle",), "river")
    parent = ForeignMatch(
        "manifestations", "item_manifestation_id", "manifestation_id", subtitle, True
    )
    found, expected = _both(cache, "items", parent)
    assert found == expected != set()
    number = IdentifierMatch(
        "entity_identifier_scheme",
        "entity_identifier_value",
        "isbn13",
        _isbn(7),
    )
    child = ForeignMatch(
        "entity_identifiers", "manifestation_id", "entity_identifier_entity_id", number
    )
    found, expected = _both(cache, "manifestations", child)
    assert found == expected
    assert len(found) == 1


def test_what_it_cannot_answer_is_left_to_the_other_way(library):
    _, _, cache = library
    engine = cache._query_engine
    assert (
        WholeTableSearch(engine).matching("works", CountMatch("work_title", "gte", 1))
        is None
    )


def test_a_dangling_link_is_still_reported(library):
    db, _, cache = library
    where = LinkedMatch(
        db.driver_wrapper.get_link_spec("works", "tags"), TextMatch(("tag",), "river")
    )
    tags = cache.storage.get_main_table("tags")
    linked = next(iter(cache.storage.get_link_table("works", "tags")._by_dst))
    row = tags._rows_by_id.pop(linked)
    tags._row_order.remove(linked)
    tags.forget_copies()
    try:
        cache._query_engine.reset()
        assert WholeTableSearch(cache._query_engine).matching("works", where) is None
        with pytest.raises(MissingSearchReference):
            cache.query(CacheQuery("works", where=where))
    finally:
        tags._rows_by_id[linked] = row
        tags._row_order.append(linked)
        tags._row_order.sort()
        tags.forget_copies()


def test_a_search_does_not_follow_the_links_of_every_candidate(library, monkeypatch):
    _, catalog, cache = library
    cache._query_engine.reset()

    def walk(*args):
        raise AssertionError("The search started from each candidate")

    monkeypatch.setattr(PredicateEvaluator, "relations", walk)
    plan = catalog.search.compile("tag:river")
    assert cache.query(plan).total_count


def test_the_quick_text_test_agrees_with_the_search_key():
    pick = random.Random(3)
    pieces = [
        "a",
        "B",
        "ab",
        " ",
        "  ",
        "\t",
        "\u00a0",
        "ß",
        "SS",
        "ﬁ",
        "İ",
        "é",
        "e\u0301",
        "7",
    ]
    for _ in range(20_000):
        value = pick.choice(
            ["".join(pick.choices(pieces, k=pick.randint(0, 6))), None, 77, 7.5, True]
        )
        term = text_key("".join(pick.choices(pieces, k=pick.randint(1, 3)))) or ""
        exact = pick.random() < 0.3
        key = text_key(value)
        expected = key is not None and (key == term if exact else term in key)
        assert text_test(term, exact=exact)(value) is expected, (value, term, exact)
