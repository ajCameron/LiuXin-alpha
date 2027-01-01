"""Check the efficiency helpers on real PostgreSQL in disposable schemas."""

from __future__ import annotations

from contextlib import closing

import pytest

from LiuXin_alpha.catalog.catalog import Catalog
from LiuXin_alpha.databases.db_types.macro_types import LinkValue
from LiuXin_alpha.databases.ordered_pages import PageRequest, read_ordered_page
from LiuXin_alpha.databases.query_indexes import (
    POSTGRES_ORDER_INDEXES,
    QUERY_INDEXES,
)
from LiuXin_alpha.errors import DatabaseIntegrityError
from tests.databases.test_transaction_ownership_postgres_live import (
    pg_database as pg_database,
)


@pytest.mark.parametrize("route", ("macros", "driver"))
def test_postgres_batch_normalization_reloads_policy_per_operation(
    pg_database, monkeypatch, route
):
    """Portable and mixed-table direct batches share policy reads without stale keys."""
    db, _, _ = pg_database
    reads = []
    original = db.driver.direct_iter_normalized_identity_specs

    def declarations(*, table=None):
        reads.append(table)
        return original(table=table)

    monkeypatch.setattr(
        db.driver, "direct_iter_normalized_identity_specs", declarations
    )

    def insert(values):
        if route == "macros":
            db.macros.insert_rows("tags", ({"tag": value} for value in values))
        else:
            db.driver.direct_add_multiple_simple_row_dicts(
                [{"tag": value} for value in values]
                + [{"label_text": f"Label {value}"} for value in values]
            )

    insert([f"  Ａ Value {i}  " for i in range(50)])
    assert reads == (["tags"] if route == "macros" else ["tags", "labels"])
    tags = db.macros.get_rows("tags", order_by=("tag_id",))
    assert [row["tag_phash"] for row in tags] == [f"a value {i}" for i in range(50)]
    with db.macros.transaction() as conn:
        conn.execute(
            "UPDATE normalized_identities SET normalized_identity_normalization_profile = ? "
            "WHERE normalized_identity_table_name = ?",
            ("unicode_nfc_trim_casefold", "tags"),
        )
    reads.clear()
    insert(["  Ｂ Value  "])
    assert reads == (["tags"] if route == "macros" else ["tags", "labels"])
    assert (
        db.macros.get_rows("tags", where={"tag": "  Ｂ Value  "})[0]["tag_phash"]
        == "ｂ value"
    )


def test_postgres_pages_aggregates_and_batched_graphs(pg_database):
    db, _, _ = pg_database
    macros = db.macros
    macros.insert_rows("works", ({"work_title": f"Owner {i}"} for i in range(1001)))
    owners = tuple(
        row["work_id"] for row in macros.get_rows("works", order_by=("work_id",))
    )
    expression = macros.insert_row("expressions", {"expression_label": "Shared"})
    spec = db.driver_wrapper.get_link_spec("works", "expressions")
    macros.replace_links_bulk(
        spec, {owner: (LinkValue(expression, priority=1),) for owner in owners}
    )
    linked = macros.get_linked_rows_bulk(spec, owners)
    assert len(linked) == 1001
    assert all(rows[0].row["expression_id"] == expression for rows in linked.values())
    linked[owners[0]][0].row["expression_label"] = "local copy"
    assert linked[owners[-1]][0].row["expression_label"] == "Shared"
    counts = macros.get_link_counts_bulk(spec, owners)
    assert all(
        count == {"links": 1, "distinct": 1, "missing": 0} for count in counts.values()
    )
    page, complete = macros.get_rows_page("works", after_id=owners[500], limit=20)
    assert not complete
    assert [row["work_id"] for row in page] == list(owners[501:521])
    assert macros.aggregate_rows("works")["count"] == 1001
    assert macros.has_rows("works", where={"work_id": owners[-1]})
    with pytest.raises(RuntimeError, match="rollback batch"):
        with macros.transaction():
            macros.delete_rows_where("works", where={"work_id": owners[-1]})
            assert not macros.has_rows("works", where={"work_id": owners[-1]})
            raise RuntimeError("rollback batch")
    assert macros.has_rows("works", where={"work_id": owners[-1]})
    # The PostgreSQL adapter must preserve search semantics via bounded pages.
    assert not macros.supports_normalized_search()
    assert (
        Catalog(db).search.find('work.title:"=owner 1000"')[0]["work_id"] == owners[-1]
    )


def test_postgres_late_staged_failure_restores_links_and_releases_temporary_tables(
    pg_database,
):
    import psycopg2

    db, _, _ = pg_database
    macros = db.macros
    owner = macros.insert_row("works", {"work_title": "Rollback owner"})
    targets = [
        macros.insert_row("expressions", {"expression_label": str(i)}) for i in range(3)
    ]
    spec = db.driver_wrapper.get_link_spec("works", "expressions")
    initial = macros.replace_links(spec, owner, [LinkValue(i) for i in targets[:2]])
    with macros.transaction() as conn:
        with pytest.raises((psycopg2.IntegrityError, DatabaseIntegrityError)):
            macros.replace_links_bulk(
                spec, {owner: (LinkValue(targets[2]), LinkValue(999999))}
            )
        assert macros.get_link_rows(spec, owner) == initial
        assert (
            conn.execute(
                "SELECT count(*) FROM pg_class WHERE relnamespace=pg_my_temp_schema() AND relname LIKE 'liuxin_links_%'"
            ).fetchone()[0]
            == 0
        )
        # The failed inner savepoint must not leave the enclosing unit aborted.
        macros.upsert_links(spec, owner, (LinkValue(targets[0], priority=2),))
    assert len(macros.get_link_rows(spec, owner)) == 2


def test_postgres_query_index_migration_checks_definitions_and_obeys_outer_rollback(
    pg_database,
):
    db, _, _ = pg_database
    macros = db.macros
    with macros.transaction() as conn:
        indexes = (*QUERY_INDEXES, *POSTGRES_ORDER_INDEXES)
        for index in indexes:
            conn.execute(f'DROP INDEX IF EXISTS "{db.driver.schema}"."{index.name}"')
    wanted = tuple(index.name for index in indexes)
    assert macros.audit_query_indexes().missing == wanted
    with pytest.raises(RuntimeError, match="rollback migration"):
        with macros.transaction():
            assert macros.migrate_query_indexes().created == wanted
            raise RuntimeError("rollback migration")
    assert macros.audit_query_indexes().missing == wanted
    assert macros.migrate_query_indexes().created == wanted
    assert macros.migrate_query_indexes().clean
    assert macros.migrate_query_indexes().created == ()
    with macros.transaction() as conn:
        index = QUERY_INDEXES[0]
        conn.execute(f'DROP INDEX "{db.driver.schema}"."{index.name}"')
        conn.execute(
            f'CREATE INDEX "{index.name}" ON "{db.driver.schema}".annotations (annotation_kind)'
        )
    assert macros.audit_query_indexes().conflicts == (index.name,)
    with pytest.raises(DatabaseIntegrityError, match="Conflicting query indexes"):
        macros.migrate_query_indexes()


@pytest.mark.parametrize("index", POSTGRES_ORDER_INDEXES, ids=lambda index: index.name)
def test_postgres_reads_a_list_in_order_from_its_index(pg_database, index):
    """It is ignored without a word unless it says exactly what the query does."""
    db, _, _ = pg_database
    macros = db.macros
    assert macros.audit_query_indexes().clean  # A new library has them.
    with macros.transaction() as conn:
        column = index.columns[0]
        conn.execute(
            f'INSERT INTO "{db.driver.schema}".{index.table} ({column}) VALUES (?)',
            ("Emma",),
        ).close()
    asked = []
    with macros.read_transaction() as conn:
        conn.execute("SET LOCAL enable_seqscan = off").close()
        conn.execute("SET LOCAL enable_sort = off").close()
        execute = conn.execute

        def explain(sql, values=()):
            if "ORDER BY" in sql:
                with closing(execute("EXPLAIN " + sql, values)) as cursor:
                    asked.append(" ".join(str(tuple(row)[0]) for row in cursor))
            return execute(sql, values)

        conn.execute = explain
        try:
            for descending in (False, True):
                read_ordered_page(
                    macros,
                    PageRequest(index.table, index.columns[0], descending=descending),
                )
        finally:
            del conn.execute
    assert len(asked) == 2
    assert all(index.name in plan and "Sort" not in plan for plan in asked), asked


def test_postgres_refuses_another_index_by_the_name_of_an_ordered_one(pg_database):
    db, _, _ = pg_database
    macros = db.macros
    index = POSTGRES_ORDER_INDEXES[0]
    for keys in (
        "lower(work_title), work_id",
        'work_title COLLATE "C", work_id',
        'lower(work_sort_title) COLLATE "C", work_id',
        'lower(work_title) COLLATE "C" DESC, work_id',
        'lower(work_title) COLLATE "C"',
    ):
        with macros.transaction() as conn:
            conn.execute(f'DROP INDEX "{db.driver.schema}"."{index.name}"')
            conn.execute(
                f'CREATE INDEX "{index.name}" ON "{db.driver.schema}".works ({keys})'
            )
        assert macros.audit_query_indexes().conflicts == (index.name,), keys
