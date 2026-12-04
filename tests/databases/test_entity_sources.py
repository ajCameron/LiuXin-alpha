"""Check the table linking catalogue entities to the Provider records they came from."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator

import pytest

from LiuXin_alpha.databases import entity_sources
from LiuXin_alpha.databases.entity_sources import EntitySource


@pytest.fixture
def connection() -> Iterator[sqlite3.Connection]:
    connection = sqlite3.connect(":memory:")
    try:
        yield connection
    finally:
        connection.close()


def _link(entity_type: str, entity_id: int, external_id: str = "84") -> EntitySource:
    return EntitySource(
        entity_type, entity_id, "shelf", "ebook", external_id, "r1", "providers.promote"
    )


def test_reads_do_not_install_and_install_is_idempotent(
    connection: sqlite3.Connection,
) -> None:
    assert entity_sources.for_record(connection, "shelf", "ebook", "84") == []
    assert entity_sources.for_entity(connection, "work", 1) == []
    assert not entity_sources.present(connection)

    entity_sources.install(connection)
    entity_sources.install(connection)

    assert entity_sources.present(connection)
    indexes = {
        row[0]
        for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='index' AND tbl_name=?",
            (entity_sources.TABLE,),
        )
    }
    assert "entity_sources_entity_idx" in indexes


def test_links_read_back_in_write_order(connection: sqlite3.Connection) -> None:
    entity_sources.install(connection)
    stored = entity_sources.add(connection, _link("work", 3))
    entity_sources.add(connection, _link("expression", 4))
    entity_sources.add(connection, _link("work", 9, external_id="85"))

    assert stored.created_ms > 0
    found = entity_sources.for_record(connection, "shelf", "ebook", "84")
    assert [(link.entity_type, link.entity_id) for link in found] == [
        ("work", 3),
        ("expression", 4),
    ]
    assert found[0] == stored
    assert entity_sources.for_entity(connection, "work", 9)[0].external_id == "85"
    # Identity text is compared exactly, as the source gave it.
    assert entity_sources.for_record(connection, "shelf", "ebook", " 84") == []


def test_the_same_link_cannot_be_written_twice(connection: sqlite3.Connection) -> None:
    entity_sources.install(connection)
    entity_sources.add(connection, _link("work", 3))

    with pytest.raises(sqlite3.IntegrityError):
        entity_sources.add(connection, _link("work", 3))


@pytest.mark.parametrize(
    "values, message",
    [
        (("shelf", 1, "p", "k", "x", None, "o"), "Unknown entity type"),
        (("work", 0, "p", "k", "x", None, "o"), "positive integer"),
        (("work", True, "p", "k", "x", None, "o"), "positive integer"),
        (("work", 1, "", "k", "x", None, "o"), "provider_id"),
        (("work", 1, "p", "k", "x", None, ""), "origin"),
    ],
)
def test_links_are_validated(values: tuple[object, ...], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        EntitySource(*values)  # type: ignore[arg-type]


def test_sqlite_deletes_remove_links_and_install_repairs_the_trigger(
    connection: sqlite3.Connection,
) -> None:
    # SQLite reuses the highest deleted id, so a stale link could name a new Work.
    connection.execute("CREATE TABLE works (work_id INTEGER PRIMARY KEY)")
    connection.execute("INSERT INTO works (work_id) VALUES (1)")
    entity_sources.install(connection)
    entity_sources.add(connection, _link("work", 1))
    entity_sources.add(connection, _link("expression", 1))

    connection.execute("DELETE FROM works WHERE work_id = 1")
    connection.execute("INSERT INTO works (work_id) VALUES (NULL)")

    assert connection.execute("SELECT max(work_id) FROM works").fetchone() == (1,)
    assert entity_sources.for_entity(connection, "work", 1) == []
    # Another type's row with the same id is left alone.
    assert len(entity_sources.for_entity(connection, "expression", 1)) == 1

    connection.execute('DROP TRIGGER "liuxin_entity_sources_works_delete"')
    entity_sources.install(connection)
    entity_sources.add(connection, _link("work", 1))
    connection.execute("DELETE FROM works WHERE work_id = 1")
    assert entity_sources.for_entity(connection, "work", 1) == []
