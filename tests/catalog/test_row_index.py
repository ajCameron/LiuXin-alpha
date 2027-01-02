"""
Check that the matchers' row indexes return exactly what a full scan would, and stay current.

The trigram bound is checked by brute force over random near-miss pairs. On a
real catalogue, the Work, Agent, Tag and identifier matchers are compared with
and without their index, and the indexes are checked to follow inserts, title
changes and deletes, including writes from another connection and writes inside
an open transaction.
"""

from __future__ import annotations

import random
import time
import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.catalog.api.common import MetadataCandidate
from LiuXin_alpha.catalog.matching import row_index
from LiuXin_alpha.catalog.matching.policy import normalise_match_text, text_similarity
from LiuXin_alpha.catalog.matching.row_index import (
    RowIndex,
    refresh_indexes,
    required_shared_trigrams,
    trigram_tokens,
)
from LiuXin_alpha.core.library_services import LibraryServices
from LiuXin_alpha.databases.search_functions import TEXT_KEY_FUNCTION, text_key

THRESHOLD = 0.88
WORDS = ("frankenstein", "the", "modern", "prometheus", "last", "man", "and", "a", "of")


def _mutate(rng: random.Random, text: str) -> str:
    """
    Apply up to three random character insertions, deletions or substitutions.

    Example:
        >>> _mutate(random.Random(1), "abc") != None
        True


    :param rng: Random source.
    :param text: Text to change.
    :return: A nearby text.
    """
    chars = list(text)
    for _ in range(rng.randint(0, 3)):
        position = rng.randint(0, len(chars))
        action = rng.choice("ids")
        if action == "i" or not chars:
            chars.insert(position, rng.choice("abcdefghij "))
        elif action == "d":
            del chars[min(position, len(chars) - 1)]
        else:
            chars[min(position, len(chars) - 1)] = rng.choice("abcdefghij ")
    return "".join(chars)


def test_texts_reaching_the_threshold_always_share_enough_trigrams() -> None:
    """
    Every pair ``text_similarity`` scores at least 0.88 shares the trigrams the filter requires.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :return: None.
    """
    rng = random.Random(20261217)
    checked = 0
    for _ in range(20_000):
        base = " ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 5)))
        query = normalise_match_text(_mutate(rng, base))
        other = normalise_match_text(_mutate(rng, base))
        if not query or not other or text_similarity(query, other) < THRESHOLD:
            continue
        shared = len(set(trigram_tokens(query)) & set(trigram_tokens(other)))
        assert shared >= required_shared_trigrams(len(query), THRESHOLD), (query, other)
        checked += 1
    assert checked > 1_000


def _open(path: str, *, create: bool) -> Any:
    """
    Open a catalogue as Core does, with the change log.

    Example:
        >>> _open("library.sqlite", create=True)  # doctest: +SKIP


    :param path: Catalogue path.
    :param create: Whether to create it.
    :return: LibraryServices context manager.
    """
    return LibraryServices.open(
        database_path=path,
        db_type="SQLite",
        create=create,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    )


@pytest.fixture
def services(tmp_path: Path) -> Iterator[Any]:
    """
    Open a new catalogue as Core does, with the change log.

    Example:
        >>> services(tmp_path)  # doctest: +SKIP


    :param tmp_path: Pytest temporary folder.
    :return: Open LibraryServices.
    """
    with _open(str(tmp_path / "library.sqlite"), create=True) as opened:
        yield opened


def _titles(count: int, seed: int) -> list[str]:
    """
    Make Work titles with many near-duplicates.

    Example:
        >>> len(_titles(3, 1))
        3


    :param count: How many.
    :param seed: Random seed.
    :return: Titles.
    """
    rng = random.Random(seed)
    titles: list[str] = []
    for _ in range(count):
        if titles and rng.random() < 0.4:
            titles.append(_mutate(rng, rng.choice(titles)))
        else:
            titles.append(" ".join(rng.choice(WORDS) for _ in range(rng.randint(1, 4))))
    return titles


def _scan_only(monkeypatch: pytest.MonkeyPatch) -> None:
    """
    Make every matcher fall back to its full scan.

    Example:
        >>> _scan_only(monkeypatch)  # doctest: +SKIP


    :param monkeypatch: Pytest fixture.
    :return: None.
    """
    for module in ("work_matcher", "agent_matcher", "exact_matcher"):
        monkeypatch.setattr(
            f"LiuXin_alpha.catalog.matching.{module}.candidate_rows",
            lambda *args, **kwargs: None,
        )
    monkeypatch.setattr(row_index, "candidate_rows", lambda *args, **kwargs: None)


def _summary(result: Any) -> tuple[Any, ...]:
    """
    Reduce a MatchResult to what callers act on.

    Example:
        >>> _summary(result)  # doctest: +SKIP


    :param result: MatchResult.
    :return: Decision, ID, alternatives and confidence.
    """
    return (result.decision, result.entity_id, tuple(result.alternatives), result.confidence)


def test_matchers_decide_the_same_with_and_without_their_indexes(
    services: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """
    Work, Agent, Tag and identifier decisions match the full scan's, for many near-miss queries.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param services: Open catalogue.
    :param monkeypatch: Pytest fixture used for the scan-only pass.
    :return: None.
    """
    catalog = services.core_services.catalog
    titles = _titles(300, 7)
    for title in titles:
        catalog.works.create({"title": title})
    names = ["Mary Shelley", "Percy Shelley", "Ada Lovelace", "mary  shelley"]
    for name in names:
        catalog.agents.create({"name": name})
    for tag in ("Gothic", "Horror", "Science Fiction"):
        catalog.tags.create({"tag": tag})
    rng = random.Random(3)
    queries = [_mutate(rng, rng.choice(titles)) for _ in range(150)] + ["", "zzz"]

    def decide() -> list[tuple[Any, ...]]:
        """
        Run every query through the matchers.

        Example:
            >>> decide()  # doctest: +SKIP


        :return: One summary per query.
        """
        out = [_summary(catalog.works.match(MetadataCandidate({"title": q}))) for q in queries]
        out += [
            _summary(catalog.agents.match(MetadataCandidate({"name": name})))
            for name in [*names, "MARY SHELLEY", "Nobody"]
        ]
        out += [
            _summary(catalog.tags.exact(tag))
            for tag in ("GOTHIC", " gothic", "Horror", "science  fiction", "None")
        ]
        out += [
            _summary(
                catalog.works.match(
                    MetadataCandidate(
                        {"title": "Frankenstein"},
                        hints={"identifiers": [{"scheme": "isbn", "value": "9780306406157"}]},
                    )
                )
            )
        ]
        return out

    indexed = decide()

    def no_scan() -> None:
        """
        Fail if a matcher falls back to reading every row.

        Example:
            >>> no_scan()  # doctest: +SKIP


        :return: Never returns.
        :raises AssertionError: Always.
        """
        raise AssertionError("a matcher read every row")

    with monkeypatch.context() as patched:
        for name in ("works", "agents", "tags", "identifiers"):
            patched.setattr(getattr(catalog, name), "_all_rows", no_scan)
        assert decide() == indexed
    with monkeypatch.context() as patched:
        _scan_only(patched)
        scanned = decide()
    assert indexed == scanned
    assert any(item[0] == "match" for item in indexed)
    assert any(item[0] == "ambiguous" for item in indexed)


def _title_ids(catalog: Any, title: str) -> set[int]:
    """
    Look a title up through the refreshed Work index.

    Example:
        >>> _title_ids(catalog, "Emma")  # doctest: +SKIP
        {3}


    :param catalog: Catalog.
    :param title: Query title.
    :return: Candidate Work IDs.
    """
    index = row_index.index_for(
        catalog.works, "work-titles", texts=lambda row: [row.get("work_title")]
    )
    with index.lock:
        index.refresh(catalog.works)
        return index.similar_ids(title, THRESHOLD)


def test_the_title_index_follows_inserts_changes_and_deletes(services: Any) -> None:
    """
    The change log brings new, retitled and deleted Works into the index, from any connection.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param services: Open catalogue.
    :return: None.
    """
    catalog = services.core_services.catalog
    emma = catalog.works.create({"title": "Emma"})
    persuasion = catalog.works.create({"title": "Persuasion"})
    assert _title_ids(catalog, "emma") == {emma}

    later = catalog.works.create({"title": "Mansfield Park"})
    assert _title_ids(catalog, "Mansfield Parks") == {later}

    catalog.works.update(persuasion, {"title": "Northanger Abbey"})
    assert _title_ids(catalog, "Persuasion") == set()
    assert _title_ids(catalog, "Northanger Abbey") == {persuasion}

    catalog.works.delete(emma)
    assert _title_ids(catalog, "Emma") == set()

    path = services.database.driver.database_path
    with sqlite3.connect(path) as other:
        # The catalogue's expression indexes need its key function to write.
        other.create_function(TEXT_KEY_FUNCTION, 1, text_key, deterministic=True)
        other.execute(
            "UPDATE works SET work_title = 'Sense and Sensibility' WHERE work_id = ?",
            (later,),
        )
    assert _title_ids(catalog, "Sense and Sensibility") == {later}
    assert _title_ids(catalog, "Mansfield Park") == set()


def test_a_lookup_inside_a_transaction_sees_its_new_rows(services: Any) -> None:
    """
    Inside a write transaction the index adds new rows by ID, and catches up from the log after.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param services: Open catalogue.
    :return: None.
    """
    catalog = services.core_services.catalog
    first = catalog.works.create({"title": "Emma"})
    assert _title_ids(catalog, "Emma") == {first}
    macros = services.database.macros
    with macros.transaction():
        second = catalog.works.create({"title": "Emma"})
        assert _title_ids(catalog, "Emma") == {first, second}
        catalog.works.update(first, {"title": "Persuasion"})
    refresh_indexes([catalog.works], at_most_every=0)
    assert _title_ids(catalog, "Emma") == {second}
    assert _title_ids(catalog, "Persuasion") == {first}


def test_the_newest_rows_number_is_followed_inside_a_transaction(services: Any) -> None:
    """
    SQLite gives a number away again when the transaction which first used it is undone.

    It did so for a deleted row too, until tables were made to remember their numbers.

    An import looks names up only inside its transactions, where the index reads just the
    rows above the highest it holds. It then made a name again, or lost the book.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param services: Open catalogue.
    :return: None.
    """
    catalog = services.core_services.catalog
    macros = services.database.macros
    catalog.works.create({"title": "Emma"})
    doomed = catalog.works.create({"title": "Persuasion"})
    assert _title_ids(catalog, "Persuasion") == {doomed}
    catalog.works.delete(doomed)
    refresh_indexes([catalog.works], at_most_every=0)
    with macros.transaction():
        newer = catalog.works.create({"title": "Evelina"})
        assert newer > doomed
        assert _title_ids(catalog, "Evelina") == {newer}

    with pytest.raises(RuntimeError, match="undo"), macros.transaction():
        undone = catalog.works.create({"title": "Camilla"})
        assert _title_ids(catalog, "Camilla") == {undone}
        raise RuntimeError("undo")
    refresh_indexes([catalog.works], at_most_every=0)
    with macros.transaction():
        again = catalog.works.create({"title": "Cecilia"})
        assert again == undone
        assert _title_ids(catalog, "Cecilia") == {again}
        assert _title_ids(catalog, "Camilla") == set()


def test_catalogues_opened_again_share_and_catch_up_the_index(tmp_path: Path) -> None:
    """
    A second Catalog on the same file reuses the index and sees writes made through the first.

    Each Core plan job opens its own Catalog; sharing means the index is built
    once per process and then only caught up from the change log.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    path = str(tmp_path / "library.sqlite")
    with _open(path, create=True) as first:
        catalog = first.core_services.catalog
        emma = catalog.works.create({"title": "Emma"})
        assert _title_ids(catalog, "Emma") == {emma}
        index = row_index.index_for(catalog.works, "work-titles", texts=lambda row: [])
    with _open(path, create=False) as second:
        catalog = second.core_services.catalog
        assert row_index.index_for(catalog.works, "work-titles", texts=lambda row: []) is index
        persuasion = catalog.works.create({"title": "Persuasion"})
        assert _title_ids(catalog, "Persuasion") == {persuasion}
        assert catalog.works.match(MetadataCandidate({"title": "Emma"})).entity_id == emma


@pytest.mark.parametrize("sliced", [False, True], ids=["at once", "in slices"])
def test_changes_made_while_an_index_builds_are_in_it(
    services: Any, monkeypatch: pytest.MonkeyPatch, sliced: bool
) -> None:
    """
    Change a row already read, delete another and add one between the pages of a first build.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py -k while_an_index


    :param services: Services over a fresh catalogue.
    :param monkeypatch: Makes pages small and changes rows between them.
    :param sliced: Whether each call reads one page, and is repeated.
    :return: None.
    """
    works = services.core_services.catalog.works
    emma, persuasion, sanditon = (
        works.create({"title": title}) for title in ("Emma", "Persuasion", "Sanditon")
    )
    monkeypatch.setattr(row_index, "PAGE_SIZE", 2)
    monkeypatch.setattr(row_index, "SLICE_ROWS", 2)
    page, added = RowIndex._page, []

    def interrupted(self: RowIndex, macros: Any, after: int | None, **more: Any) -> Any:
        found = page(self, macros, after, **more)
        if not added:
            added.append(works.create({"title": "Mansfield Park"}))
            works.update(emma, {"title": "Northanger Abbey"})
            works.delete(persuasion)
        return found

    monkeypatch.setattr(RowIndex, "_page", interrupted)
    catalog = services.core_services.catalog
    unready = 0
    while sliced:
        try:
            with row_index.building_in_slices(time.monotonic()):
                works.match(MetadataCandidate({"title": "Emma"}))
            break
        except row_index.IndexBuilding:
            unready += 1
    assert unready == (1 if sliced else 0)
    assert _title_ids(catalog, "Northanger Abbey") == {emma}
    assert _title_ids(catalog, "Emma") == _title_ids(catalog, "Persuasion") == set()
    assert _title_ids(catalog, "Mansfield Park") == set(added)
    assert _title_ids(catalog, "Sanditon") == {sanditon}


def test_an_index_built_meanwhile_is_kept(services: Any) -> None:
    """
    Build two copies at once, as two jobs may, and keep the one which was ready first.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py -k built_meanwhile


    :param services: Services over a fresh catalogue.
    :return: None.
    """
    works = services.core_services.catalog.works
    emma = works.create({"title": "Emma"})
    index = RowIndex(texts=lambda row: [row["work_title"]], columns=("work_title",))
    first, second = index.built_apart(works), index.built_apart(works)
    index.adopt(first)
    index.adopt(second)
    assert index._keys_by_id is first._keys_by_id
    later = works.create({"title": "Persuasion"})
    index.refresh(works)
    assert index.similar_ids("Emma", THRESHOLD) == {emma}
    assert index.similar_ids("Persuasion", THRESHOLD) == {later}


def test_without_the_change_log_the_matchers_scan(tmp_path: Path) -> None:
    """
    An index over a repository that cannot read the log reports itself unavailable.

    Example:
        python -m pytest -q tests/catalog/test_row_index.py


    :param tmp_path: Pytest temporary folder.
    :return: None.
    """
    from types import SimpleNamespace

    repository = SimpleNamespace(
        table_name="works", id_column="work_id", _all_rows=lambda: ({"work_id": 1},)
    )
    assert (
        row_index.candidate_rows(
            repository, "work-titles", lambda index: set(), texts=lambda row: []
        )
        is None
    )
    with pytest.raises(ValueError):
        RowIndex()
