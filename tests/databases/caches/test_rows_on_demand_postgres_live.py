"""Leave tables in real PostgreSQL, whose snapshots can be older than the change log."""

from LiuXin_alpha.caches.cache import create_cache
from tests.databases.caches.test_rows_on_demand import (
    check_rows_agree,
    fill,
    held_tables,
)
from tests.databases.caches.test_search_copies import check_copies, search
from tests.databases.test_transaction_ownership_postgres_live import (
    pg_database as pg_database,
)
from tests.support.cache_rows import hold_every_row


def test_postgres_rows_and_links_agree(pg_database):
    db, _, _ = pg_database
    fill(db)
    held, asking = hold_every_row(create_cache(db)), create_cache(db)
    check_rows_agree(held, asking)
    held.close()
    asking.close()


def test_postgres_an_old_snapshot_is_never_kept(pg_database):
    """
    Read in a transaction which began before a change that the cache has already seen.

    What the cache keeps must not be the older version, since nothing would correct it.
    """
    db, metadata, independent = pg_database
    _, works = fill(db)
    cache = create_cache(db)
    first, second = works[:2]
    with db.macros.read_transaction() as connection:
        connection.execute("SELECT COUNT(*) FROM works").close()  # Fixes the snapshot.
        with independent.cursor() as cursor:
            cursor.execute(
                f'UPDATE "{metadata["schema"]}".works SET work_title = %s'
                " WHERE work_id IN (%s, %s)",
                ("Changed", first, second),
            )
        independent.commit()
        assert cache.get("works", first).value.values["work_title"] == "Emma"
        cache.storage.get_main_table("works").hold_rows()
        assert cache.get("works", second).value.values["work_title"] == "Changed"
    assert held_tables(cache) == {"works"}
    for work in (first, second):
        assert cache.get("works", work).value.values["work_title"] == "Changed"
    cache.close()


def test_postgres_a_search_never_copies_an_old_snapshot(pg_database):
    """Copy columns and links for a search, likewise from what is committed now."""
    db, metadata, independent = pg_database
    _, works = fill(db)
    cache = create_cache(db)
    with db.macros.read_transaction() as connection:
        connection.execute("SELECT COUNT(*) FROM works").close()  # Fixes the snapshot.
        with independent.cursor() as cursor:
            cursor.execute(
                f'UPDATE "{metadata["schema"]}".works SET work_title = %s'
                " WHERE work_id = %s",
                ("Changed", works[0]),
            )
        independent.commit()
        assert search(db, cache, "title:changed") == works[:1]
        assert search(db, cache, "tag:novel") == works[:2]
    cache.catch_up()
    assert not held_tables(cache)
    check_copies(db, cache)
    cache.close()
