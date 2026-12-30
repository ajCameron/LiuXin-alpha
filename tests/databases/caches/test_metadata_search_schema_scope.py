"""Reject schema changes during native search planning before returning a page."""

from contextlib import contextmanager

import pytest

from LiuXin_alpha.catalog.search import metadata_requests
from LiuXin_alpha.databases.database import search_mixin
from tests.databases.caches.test_metadata_api import (
    metadata_db as metadata_db,
)
from tests.databases.caches.test_metadata_api import (
    metadata_template as metadata_template,
)
from tests.databases.caches.test_metadata_api import (
    service,
)


@pytest.mark.parametrize("mode", [None, "schema_backed"])
def test_native_hydrated_search_validates_planning_schema(
    metadata_db, monkeypatch, mode
):
    api, cache = service(metadata_db, mode)
    try:
        api.works.create({"title": "Needle"})
        version = 0
        original_scope = metadata_db.driver.schema_read_scope
        original_compile = metadata_requests.compile_request

        @contextmanager
        def schema_scope():
            initial = version
            with original_scope():
                yield
            if initial != version:
                raise RuntimeError("schema changed while search was planned")

        def compile_then_change(*args, **kwargs):
            nonlocal version
            result = original_compile(*args, **kwargs)
            version += 1
            return result

        monkeypatch.setattr(metadata_db.driver, "schema_read_scope", schema_scope)
        monkeypatch.setattr(metadata_requests, "compile_request", compile_then_change)
        with pytest.raises(
            RuntimeError, match="schema changed while search was planned"
        ):
            api.works.search("title:Needle")
    finally:
        if cache is not None:
            cache.close()


def test_materialized_rows_validate_one_schema_scope(metadata_db, monkeypatch):
    api, _ = service(metadata_db, None)
    api.works.create({"title": "Needle"})
    version = 0
    original_scope = metadata_db.driver.schema_read_scope
    original_row = search_mixin.Row

    @contextmanager
    def schema_scope():
        initial = version
        with original_scope():
            yield
        if initial != version:
            raise RuntimeError("schema changed while rows were wrapped")

    def row_then_change(*args, **kwargs):
        nonlocal version
        row = original_row(*args, **kwargs)
        version += 1
        return row

    monkeypatch.setattr(metadata_db.driver, "schema_read_scope", schema_scope)
    monkeypatch.setattr(search_mixin, "Row", row_then_change)
    with pytest.raises(RuntimeError, match="schema changed while rows were wrapped"):
        metadata_db.get_all_rows("works", iterator_return=False)
