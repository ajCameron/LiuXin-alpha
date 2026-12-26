"""A cache refresh reads all of its changed rows together, and reads the same rows."""

from collections import Counter

import pytest

from LiuXin_alpha.caches.cache import create_cache
from LiuXin_alpha.caches.cache_plugins.schema_backed.common import _current_rows
from tests.databases.caches.test_metadata_api import (
    metadata_db as metadata_db,
)
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.databases.caches.test_metadata_api import service, stack


def typed(row):
    return {column: (type(value), value) for column, value in row.items()}


def test_every_table_reads_the_same_rows_together_as_one_by_one(metadata_db):
    api, _ = service(metadata_db, None)
    stack(api)
    compared = set()
    cache = create_cache(metadata_db, "schema_backed")
    links = {table.table for table in cache.storage._link_tables.values()}
    for table in sorted({*cache.storage._main_tables, *links}):
        if metadata_db.driver_wrapper.get_id_column(table) is None:
            continue
        ids = [
            row.row_id
            for row in metadata_db.get_all_rows(table, iterator_return=False)
            if isinstance(row.row_id, int)
        ][:40]
        if not ids:
            continue
        together = _current_rows(metadata_db, table, [*ids, *ids, 10**9])
        assert list(together) == sorted(ids)
        for row_id in ids:
            alone = metadata_db.get_row_from_id(table, row_id).row_dict
            assert typed(together[row_id]) == typed(alone), (table, row_id)
        compared.add(table)
    assert {"works", "expressions", "manifestations", "items"} <= compared
    assert compared & links


@pytest.mark.parametrize("works", [2, 12])
def test_refresh_does_not_open_a_connection_for_each_row(
    metadata_db, monkeypatch, works
):
    api, cache = service(metadata_db, "schema_backed")
    made = [stack(api).result.work_id for _ in range(works)]
    for number, work in enumerate(made):
        metadata_db.macros.update_row("works", work, {"work_title": f"Changed {number}"})
    opened = Counter()
    connect = metadata_db.driver.get_connection

    def counted(*args, **kwargs):
        opened["connections"] += 1
        return connect(*args, **kwargs)

    monkeypatch.setattr(metadata_db.driver, "get_connection", counted)
    cache.storage.reload_ids("works", made)
    assert opened["connections"] <= 1
    table = cache.storage._main_tables["works"]
    assert [table._rows_by_id[work]["work_title"] for work in made] == [
        f"Changed {number}" for number in range(works)
    ]
