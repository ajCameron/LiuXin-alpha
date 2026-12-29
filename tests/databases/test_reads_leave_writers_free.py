"""
Check that no second connection is used while the first still has a read open.

A SQLite writer about to commit waits for open reads to end and lets no new one start. So
code which opens a second read during its first waits for the writer, and the writer for
it, until both give up with "database is locked".
"""

import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from LiuXin_alpha.catalog.matching import row_index
from LiuXin_alpha.core.library_services import LibraryServices
from LiuXin_alpha.databases.connection_hooks import SQLiteCompletionCursor


@pytest.fixture(params=["SQLite", "SQLite_apsw"])
def library(request: Any, tmp_path: Path) -> Iterator[Any]:
    """Open a new catalogue which holds two Tags."""
    if request.param == "SQLite_apsw":
        pytest.importorskip("apsw")
    with LibraryServices.open(
        database_path=str(tmp_path / "library.sqlite"),
        db_type=request.param,
        create=True,
        backup=False,
        storage_startup_on_add=False,
        enable_maintenance=False,
    ) as opened:
        for text in ("Austen", "Shelley"):
            opened.database.macros.insert_row("tags", {"tag": text})
        yield opened


@pytest.fixture
def blocked(library: Any, monkeypatch: pytest.MonkeyPatch) -> Iterator[list[str]]:
    """List each statement started while another connection's read kept a writer out."""
    found: list[str] = []
    execute = SQLiteCompletionCursor.execute
    path = library.database.metadata["database_path"]
    writer = sqlite3.connect(path, timeout=0, isolation_level=None)

    def watched(self: Any, sql: str, parameters: Any = ()) -> Any:
        if not self.connection.in_transaction:
            try:
                writer.execute("BEGIN EXCLUSIVE")
                writer.execute("ROLLBACK")
            except sqlite3.OperationalError:
                found.append(sql)
        return execute(self, sql, parameters)

    monkeypatch.setattr(SQLiteCompletionCursor, "execute", watched)
    yield found
    writer.close()


def _forget_types(library: Any) -> Any:
    """Make the driver look column types up again, as a newly opened library does."""
    driver = library.database.driver
    getattr(driver, driver._DECLARED_TYPES_CACHE_ATTR, {}).clear()
    return driver


READS = {
    "all rows": lambda driver: driver.direct_get_all_rows("tags"),
    "any query": lambda driver: list(
        driver.direct_iterator_return(
            "SELECT * FROM tags",
            driver.direct_get_column_headings("tags"),
            table="tags",
        )
    ),
    "each row": lambda driver: list(driver.direct_get_row_dict_iterator("tags")),
    "search": lambda driver: driver.direct_search_table("tags", "tag_scratch", None),
    "search by columns": lambda driver: driver.direct_multi_column_search(
        [("tag_id", ">", 0)]
    ),
}


@pytest.mark.parametrize("read", READS)
def test_rows_are_read_with_one_connection_at_a_time(
    library: Any, blocked: list[str], read: str
) -> None:
    assert READS[read](_forget_types(library))
    assert blocked == []


def test_a_name_index_catches_up_with_one_connection_at_a_time(
    library: Any, blocked: list[str]
) -> None:
    works = library.core_services.catalog.works
    emma = works.create({"title": "Emma"})
    index = row_index.index_for(works, "work-titles", texts=lambda row: [row["work_title"]])
    with index.lock:
        index.refresh(works)
    works.update(emma, {"title": "Persuasion"})
    blocked.clear()

    row_index.refresh_indexes([works], at_most_every=0)

    assert blocked == []
    assert index.similar_ids("Persuasion", 0.88) == {emma}
